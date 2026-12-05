#!/usr/bin/env python3
"""Retain and reproduce the existing offline queue calibration CLI's output.

Input labels are supplied by the caller; no order or market source is accessed.
Use a trusted executable, separately selected input/binary digests and a
private, quiescent output parent. Offline review never executes a binary.
"""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import stat
import subprocess
import sys
import tempfile

import acquire_depth_evidence as evidence
from production_release_gate import identity, open_directory, read_regular

MAX_INPUT = 32 * 1024 * 1024
MAX_REPORT = 8 * 1024 * 1024
MAX_BINARY = 512 * 1024 * 1024
MAX_SELECTION = 16 * 1024
MAX_OBSERVATIONS = 10000
MAX_FACTORS = 1001
TIMEOUT = 120
HEX = re.compile(r"[0-9a-f]{64}")
MODEL = "isolated-visible-queue-v1"
METADATA = ("dataset_id", "dataset_version", "market_source", "order_fill_source",
            "evidence", "venue", "symbol", "max_snapshot_age_ms")
INPUT_FIELDS = set(METADATA) | {"holdout_start", "factors", "observations"}
REPORT_FIELDS = set(METADATA) | {
    "model", "holdout_start", "selected_factor", "tied_training_candidates",
    "training_candidates", "holdout", "holdout_predictions", "training_identifiable",
}
SCORE_FIELDS = {"samples", "mean_absolute_fill_fraction_error",
                "mean_predicted_fill_fraction", "mean_observed_fill_fraction",
                "predicted_full_fills", "observed_full_fills", "full_fill_mismatches"}
PREDICTION_FIELDS = {"order_id", "accepted_at", "observed_until", "visible_ahead",
                     "eligible_volume", "quantity", "observed_filled", "predicted_filled"}
SELECTION_FIELDS = {"schema_version", "kind", "input_sha256", "report_sha256",
                    "binary_sha256", "evidence", "observation_count", "factor_count",
                    "selected_factor", "independent_provenance_verified",
                    "deployment_authorized"}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def valid_digest(value):
    return type(value) is str and HEX.fullmatch(value) is not None


def bounded_string(value):
    return type(value) is str and 0 < len(value.strip()) <= 1024 and len(value) <= 1024


def decimal(value):
    # The Rust CLI serializes Decimal fields as strings. Allow JSON numeric
    # input too, preserving precision in the input parser.
    require(type(value) in (str, int, Decimal), "invalid decimal type")
    require(len(str(value)) <= 128, "decimal too long")
    result = Decimal(value)
    require(result.is_finite() and result.copy_abs() <= Decimal("79228162514264337593543950335"),
            "decimal outside bounds")
    return result


def timestamp(value):
    # Preserve nanosecond ordering across equivalent timezone spellings.
    require(type(value) is str and len(value) <= 40, "invalid calibration timestamp")
    match = re.fullmatch(r"([0-9]{4}-[0-9]{2}-[0-9]{2}T(?:[01][0-9]|2[0-3]):"
                         r"[0-5][0-9]:[0-5][0-9])(?:\.([0-9]{1,9}))?"
                         r"(Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])", value)
    require(match is not None, "invalid calibration timestamp")
    whole, fraction, zone = match.groups()
    utc = datetime.fromisoformat(whole + ("+00:00" if zone == "Z" else zone)).astimezone(timezone.utc)
    return utc, int((fraction or "").ljust(9, "0"))


def input_shape(value):
    require(type(value) is dict and set(value) == INPUT_FIELDS, "unexpected input fields")
    for key in METADATA:
        if key == "max_snapshot_age_ms":
            require(type(value[key]) is int and 0 < value[key] <= 2**32-1,
                    "invalid snapshot age")
        else:
            require(bounded_string(value[key]), "invalid input metadata")
    require(value["evidence"] in ("synthetic", "recorded"), "unexpected source classification")
    boundary = timestamp(value["holdout_start"])
    factors = value["factors"]
    require(type(factors) is list and 2 <= len(factors) <= MAX_FACTORS,
            "invalid factor count")
    grid = sorted(decimal(f) for f in factors)
    require(len(set(grid)) == len(grid) and grid[0] >= 0 and grid[-1] <= 1,
            "invalid factor grid")
    observations = value["observations"]
    require(type(observations) is list and 2 <= len(observations) <= MAX_OBSERVATIONS,
            "invalid observation count")
    orders = {}
    holdout = []
    previous_end = None
    for observation in observations:
        require(type(observation) is dict, "invalid observation")
        order = observation.get("order_id")
        require(bounded_string(order) and order not in orders, "invalid order identity")
        start, accepted, end = (timestamp(observation["snapshot"]["timestamp"]),
                                timestamp(observation["accepted_at"]),
                                timestamp(observation["observed_until"]))
        require(start <= accepted < end and (previous_end is None or previous_end < start),
                "overlapping or unordered observation")
        if end < boundary:
            pass
        elif start >= boundary:
            holdout.append(order)
        else:
            raise ValueError("observation crosses selected boundary")
        previous_end = end
        orders[order] = observation
    require(0 < len(holdout) < len(orders), "empty training or holdout partition")
    return grid, orders, holdout


def validate_score(score, count):
    require(type(score) is dict and set(score) == SCORE_FIELDS, "unexpected score fields")
    require(type(score["samples"]) is int and score["samples"] == count and count > 0,
            "invalid score sample count")
    for key in ("mean_absolute_fill_fraction_error", "mean_predicted_fill_fraction",
                "mean_observed_fill_fraction"):
        require(0 <= decimal(score[key]) <= 1, "invalid fill fraction")
    for key in ("predicted_full_fills", "observed_full_fills", "full_fill_mismatches"):
        require(type(score[key]) is int and 0 <= score[key] <= count, "invalid fill count")
    p, o, m = (score[k] for k in ("predicted_full_fills", "observed_full_fills",
                                 "full_fill_mismatches"))
    require(abs(p-o) <= m <= min(p+o, 2*count-p-o) and (p+o-m) % 2 == 0,
            "inconsistent full fill counts")


def report_shape(value, report):
    """Structural cross-checks, not an independent implementation of the model."""
    grid, orders, holdout = input_shape(value)
    require(type(report) is dict and set(report) == REPORT_FIELDS and report["model"] == MODEL,
            "unexpected calibration report")
    for key in METADATA:
        require(type(report[key]) is type(value[key]) and report[key] == value[key],
                "report metadata mismatch")
    require(timestamp(report["holdout_start"]) == timestamp(value["holdout_start"]),
            "report holdout boundary mismatch")
    predictions = report["holdout_predictions"]
    require(type(predictions) is list and len(predictions) == len(holdout),
            "invalid holdout prediction count")
    seen = set()
    predicted_full = observed_full = mismatches = 0
    for prediction, expected_order in zip(predictions, holdout):
        require(type(prediction) is dict and set(prediction) == PREDICTION_FIELDS,
                "unexpected prediction fields")
        order = prediction["order_id"]
        require(type(order) is str and order == expected_order and order not in seen,
                "unexpected holdout order")
        seen.add(order)
        for key in ("accepted_at", "observed_until"):
            require(timestamp(prediction[key]) == timestamp(orders[order][key]),
                    "prediction time mismatch")
        qty, observed, predicted, visible, volume = (
            decimal(prediction[key]) for key in ("quantity", "observed_filled",
                "predicted_filled", "visible_ahead", "eligible_volume"))
        require(qty > 0 and 0 <= observed <= min(qty, volume) and
                0 <= predicted <= min(qty, volume) and visible >= 0, "invalid prediction quantity")
        require(qty == decimal(orders[order]["quantity"]) and
                observed == decimal(orders[order]["observed_filled"]), "prediction label mismatch")
        predicted_full += int(predicted == qty)
        observed_full += int(observed == qty)
        mismatches += int((predicted == qty) != (observed == qty))
    validate_score(report["holdout"], len(predictions))
    require([report["holdout"][key] for key in ("predicted_full_fills",
             "observed_full_fills", "full_fill_mismatches")] ==
            [predicted_full, observed_full, mismatches], "holdout full fill count mismatch")
    candidates = report["training_candidates"]
    require(type(candidates) is list and len(candidates) == len(grid), "missing candidates")
    errors = []
    for candidate, factor in zip(candidates, grid):
        require(type(candidate) is dict and set(candidate) == {"factor", "training"} and
                decimal(candidate["factor"]) == factor, "candidate grid mismatch")
        validate_score(candidate["training"], len(orders)-len(predictions))
        errors.append(decimal(candidate["training"]["mean_absolute_fill_fraction_error"]))
    minimum = min(errors)
    ties = [factor for factor, error in zip(grid, errors) if error == minimum]
    require(decimal(report["selected_factor"]) == max(ties), "incorrect selected training factor")
    require(type(report["tied_training_candidates"]) is int and
            report["tied_training_candidates"] == len(ties), "incorrect training tie count")
    require(report["training_identifiable"] is (len(ties) == 1), "incorrect training minimum flag")
    return {"evidence": value["evidence"], "observation_count": len(orders),
            "factor_count": len(grid), "selected_factor": str(report["selected_factor"])}


def binary_digest(path):
    path = Path(path).absolute()
    parent = open_directory(path.parent)
    try:
        parent_before = identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = os.fstat(fd)
            require(bool(before.st_mode & (stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)),
                    "selected binary is not executable")
            h = hashlib.sha256()
            read_regular(fd, MAX_BINARY, h.update)
            require(identity(before) == identity(os.stat(path.name, dir_fd=parent,
                    follow_symlinks=False)) == identity(os.fstat(fd)), "binary changed")
            require(parent_before == identity(os.fstat(parent)) == identity(path.parent.lstat()),
                    "binary parent changed")
            return h.hexdigest(), identity(before)
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def limit_output():
    resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_REPORT, MAX_REPORT))


def execute(binary, selected, raw):
    require(valid_digest(selected), "invalid selected binary digest")
    binary = Path(binary).absolute()
    before = binary_digest(binary)
    require(before[0] == selected, "selected binary digest mismatch")
    with tempfile.TemporaryDirectory(prefix="apexes-queue-calibration-") as directory:
        root = Path(directory)
        source, output = root / "input.json", root / "report.json"
        evidence.write_bytes(source, raw)
        with output.open("xb") as stream:
            result = subprocess.run([str(binary), str(source)], stdin=subprocess.DEVNULL,
                                    stdout=stream, stderr=subprocess.DEVNULL, cwd=root,
                                    env={"PATH": os.defpath, "LC_ALL": "C", "TZ": "UTC",
                                         "HOME": str(root)}, timeout=TIMEOUT,
                                    preexec_fn=limit_output, check=False)
        require(result.returncode == 0, "calibration CLI refused input")
        require(evidence.read_bytes(source, MAX_INPUT) == raw, "CLI input changed")
        report = evidence.read_bytes(output, MAX_REPORT)
    require(binary_digest(binary) == before, "selected binary changed")
    return report


def selection_bytes(value):
    raw = (json.dumps(value, sort_keys=True, indent=2) + "\n").encode("utf-8")
    require(len(raw) <= MAX_SELECTION, "selection too large")
    return raw


def selection_for(raw, report, selected_binary):
    require(valid_digest(selected_binary), "invalid binary digest")
    summary = report_shape(evidence.parse_json(raw), evidence.parse_json(report))
    return {
        "schema_version": 1, "kind": "queue_calibration_selection",
        "input_sha256": digest(raw), "report_sha256": digest(report),
        "binary_sha256": selected_binary, **summary,
        "independent_provenance_verified": False, "deployment_authorized": False,
    }


@contextmanager
def selected_directory(root):
    """Pin the entire fixed selection before parsing any selected bytes."""
    root = Path(root).absolute()
    parent = open_directory(root)
    before = identity(os.fstat(parent))
    limits = {"selection.json": MAX_SELECTION, "input.json": MAX_INPUT,
              "report.json": MAX_REPORT}
    files = {}
    observed = {}

    def recheck(name):
        fd, info = files[name]
        require(info == identity(os.fstat(fd)) ==
                identity(os.stat(name, dir_fd=parent, follow_symlinks=False)),
                "selected file changed")

    def recheck_root():
        require(before == identity(os.fstat(parent)) == identity(root.lstat()),
                "selection directory changed")

    def read(name, limit):
        require(name in files and name not in observed and limit == limits[name],
                "unexpected selection read")
        recheck_root()
        recheck(name)
        fd, _ = files[name]
        os.lseek(fd, 0, os.SEEK_SET)
        raw = bytearray()
        read_regular(fd, limit, raw.extend)
        recheck(name)
        observed[name] = digest(raw)
        return bytes(raw)

    try:
        for name, limit in limits.items():
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
            try:
                meta = os.fstat(fd)
                require(stat.S_ISREG(meta.st_mode) and meta.st_nlink == 1
                        and 0 < meta.st_size <= limit, "invalid selected file")
                files[name] = (fd, identity(meta))
            except BaseException:
                os.close(fd)
                raise
        require(len({info[:2] for _, info in files.values()}) == len(files),
                "duplicate selected input")
        recheck_root()
        for name in files:
            recheck(name)
        yield read
        require(set(observed) == set(files), "incomplete selection read")
        # Sequential final hashes detect late byte changes, including
        # changes during optional executable replay. Not an atomic snapshot.
        for name, limit in limits.items():
            recheck(name)
            fd, _ = files[name]
            os.lseek(fd, 0, os.SEEK_SET)
            h = hashlib.sha256()
            read_regular(fd, limit, h.update)
            require(h.hexdigest() == observed[name], "selected bytes changed")
            recheck(name)
        for name in files:
            recheck(name)
        recheck_root()
    finally:
        for fd, _ in reversed(list(files.values())):
            os.close(fd)
        os.close(parent)


def verify(root, selected, *, binary=None):
    require(valid_digest(selected), "invalid selected marker digest")
    with selected_directory(root) as read:
        marker = read("selection.json", MAX_SELECTION)
        require(digest(marker) == selected, "selected marker digest mismatch")
        value = evidence.parse_json(marker)
        require(type(value) is dict and set(value) == SELECTION_FIELDS and
                type(value["schema_version"]) is int and value["schema_version"] == 1,
                "unexpected selection schema")
        raw = read("input.json", MAX_INPUT)
        report = read("report.json", MAX_REPORT)
        expected = selection_for(raw, report, value["binary_sha256"])
        require(selection_bytes(expected) == marker, "selection contract mismatch")
        if binary is not None:
            require(execute(binary, value["binary_sha256"], raw) == report,
                    "calibration reproduction differs")
    return {
        "schema_version": 1, "kind": "queue_calibration_review",
        "selection_sha256": selected, "input_sha256": value["input_sha256"],
        "report_sha256": value["report_sha256"], "binary_sha256": value["binary_sha256"],
        "evidence": value["evidence"], "observation_count": value["observation_count"],
        "factor_count": value["factor_count"], "selected_factor": value["selected_factor"],
        "selected_bytes_verified": True, "report_structure_verified": True,
        "calibration_reexecuted": binary is not None,
        "independent_provenance_verified": False, "empirical_calibration_qualified": False,
        "deployment_authorized": False,
    }


def qualify(binary, binary_sha, source, input_sha, root):
    require(valid_digest(input_sha) and valid_digest(binary_sha), "invalid selected digest")
    raw = evidence.read_bytes(source, MAX_INPUT)
    require(digest(raw) == input_sha, "selected input digest mismatch")
    input_shape(evidence.parse_json(raw))
    root = Path(root).absolute()
    root.mkdir(mode=0o700)
    evidence.sync_dir(root.parent)
    report = execute(binary, binary_sha, raw)
    selection = selection_for(raw, report, binary_sha)
    require(execute(binary, binary_sha, raw) == report, "calibration is not reproducible")
    evidence.write_bytes(root / "input.json", raw)
    evidence.write_bytes(root / "report.json", report)
    evidence.sync_dir(root)
    evidence.publish_selection(root, selection)
    return verify(root, digest(selection_bytes(selection)), binary=binary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("qualify")
    run.add_argument("--binary", required=True, type=Path)
    run.add_argument("--binary-sha256", required=True)
    run.add_argument("--input", required=True, type=Path)
    run.add_argument("--input-sha256", required=True)
    run.add_argument("--output", required=True, type=Path)
    review = sub.add_parser("verify")
    review.add_argument("root", type=Path)
    review.add_argument("--sha256", required=True)
    review.add_argument("--binary", type=Path, help="optional explicit trusted executable for replay")
    args = parser.parse_args()
    try:
        if args.command == "qualify":
            result = qualify(args.binary, args.binary_sha256, args.input, args.input_sha256, args.output)
        else:
            result = verify(args.root, args.sha256, binary=args.binary)
    except (ValueError, OSError, TypeError, KeyError, ArithmeticError, RecursionError,
            subprocess.SubprocessError, evidence.AcquisitionError):
        print("Queue calibration qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
