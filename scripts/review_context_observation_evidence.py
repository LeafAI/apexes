#!/usr/bin/env python3
"""Replay signed F04.03 evidence and a selected historical observation export.

The coverage binary is selected independently of the archive verifier. It
receives private snapshots of the same signed archive bytes, not paths to
mutable candidate files. The resulting receipt is checked against both
the custody campaign and the selected native dataset manifest. No order,
network credential, live session, or feature-closure authority is used.
"""
import argparse
from contextlib import ExitStack
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import attest_historical_rule_source as archive
import canary_audit as audit
import review_context_evidence as evidence
import review_context_qualification as review

MAX_SELECTION = 16 * 1024
MAX_MANIFEST = 32 * 1024 * 1024
MAX_EVENTS = 128 * 1024 * 1024
MAX_EVENT_COUNT = 1_000_000
MAX_RECEIPT = 64 * 1024
MANIFEST_DOMAIN = b"apexes-selected-dataset-manifest-v1\0"
ROOT_FIELDS = {
    "schema_version", "kind", "evidence_selection_sha256",
    "coverage_verifier_sha256", "manifest_sha256", "events_sha256",
}
POSITIVE = (
    "selected_dataset_integrity_verified",
    "selected_archive_rule_comparisons_verified",
    "declared_interval_partition_verified",
    "selected_observation_rule_coverage_verified",
)
NEGATIVE = (
    "upstream_completeness_verified", "archive_origin_authenticated",
    "effective_interval_continuity_authenticated", "execution_recomputed",
    "feature_closure_authorized", "trading_authorization",
)
RECEIPT_FIELDS = {
    "schema_version", "kind", "symbol", "base_currency", "quote_currency",
    "manifest_sha256", "events_sha256", "replay_sha256", "from",
    "until_exclusive", "event_count", "empty_dataset_partitions",
    "slices", *POSITIVE, *NEGATIVE,
}
SLICE_FIELDS = {
    "rule_sha256", "declaration_sha256", "response_sha256", "from",
    "until_exclusive", "event_count", "first_observation_at", "last_observation_at",
}
COPY_INPUTS = (
    ("selection", archive.MAX_SELECTION),
    ("declaration", archive.MAX_DECLARATION),
    ("response", archive.MAX_RESPONSE),
)
require = audit.require


def selected(raw, pin):
    require(review.digest(raw) == audit.sha(pin), "observation selection pin mismatch")
    spec = review.fields(audit.parse(raw, MAX_SELECTION), ROOT_FIELDS)
    require(type(spec["schema_version"]) is int and spec["schema_version"] == 1
            and spec["kind"] == "selected_f0403_observation_evidence",
            "unexpected observation evidence selection")
    for key in ROOT_FIELDS - {"schema_version", "kind"}:
        audit.sha(spec[key])
    return spec


def selected_manifest(raw, pin):
    require(hashlib.sha256(MANIFEST_DOMAIN + raw).hexdigest() == audit.sha(pin),
            "native manifest commitment mismatch")
    manifest = audit.parse(raw, MAX_MANIFEST)
    require(type(manifest) is dict and type(manifest.get("schema_version")) is int
            and manifest["schema_version"] == 2, "observation manifest schema 2 required")
    replay = audit.sha(manifest["replay_sha256"])
    rows = manifest["partitions"]
    require(type(rows) is list and 0 < len(rows) <= 100_000, "invalid partition inventory")
    count = empty = 0
    for row in rows:
        n = review.integer(row["event_count"], 0, MAX_EVENT_COUNT)
        count += n
        empty += int(n == 0)
        require(count <= MAX_EVENT_COUNT, "selected observation count exceeds capacity")
    require(count > 0, "empty selected observation export")
    return replay, count, empty


def coverage_selection(spec, base, spot_scope):
    # Construct this deterministically; the operator cannot supply a
    # second scope or historical interval to the coverage verifier.
    history = base["historical"]
    symbol, base_asset, quote_asset = spot_scope
    require(symbol == review.asset(base_asset) + review.asset(quote_asset)
            and base_asset != quote_asset, "invalid selected Spot pair")
    return {
        "schema_version": 1,
        "symbol": symbol,
        "base_currency": base_asset,
        "quote_currency": quote_asset,
        "manifest_sha256": spec["manifest_sha256"],
        "events_sha256": spec["events_sha256"],
        "from": history["from"],
        "until_exclusive": history["until_exclusive"],
        "slices": [{key: row[key] for key in
                    ("rule_sha256", "declaration_sha256", "response_sha256")}
                   for row in history["slices"]],
    }


def validate_receipt(receipt, selected_coverage, manifest_summary, custody_report):
    value = review.fields(receipt, RECEIPT_FIELDS)
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == "selected_spot_rule_observation_coverage",
            "unexpected native coverage receipt")
    for key in ("symbol", "base_currency", "quote_currency", "manifest_sha256",
                "events_sha256"):
        require(value[key] == selected_coverage[key], "native coverage selection mismatch")
    for key in ("from", "until_exclusive"):
        require(review.time_ns(value[key]) == review.time_ns(selected_coverage[key]),
                "native coverage interval mismatch")
    replay, count, empty = manifest_summary
    require(audit.sha(value["replay_sha256"]) == replay
            and review.integer(value["event_count"], 1, MAX_EVENT_COUNT) == count
            and review.integer(value["empty_dataset_partitions"], 0, 100_000) == empty,
            "native coverage disagrees with selected manifest")
    require(all(value[key] is True for key in POSITIVE)
            and all(value[key] is False for key in NEGATIVE),
            "native coverage overclaims or omits qualification")
    require(custody_report["complete_selected_evidence_package_verified"] is True
            and custody_report["selected_historical_dual_key_signatures_verified"] is True
            and custody_report["selected_historical_native_rule_comparisons_verified"] is True
            and custody_report["declared_interval_partition_verified"] is True
            and all(custody_report[key] is False for key in evidence.NEGATIVE),
            "custody evidence did not establish its limited claims")
    require(custody_report["historical_spot_symbol"] == value["symbol"]
            and review.time_ns(custody_report["selected_historical_from"])
                == review.time_ns(value["from"])
            and review.time_ns(custody_report["selected_historical_until_exclusive"])
                == review.time_ns(value["until_exclusive"]),
            "custody interval or scope differs from coverage")
    rows = value["slices"]
    pins = selected_coverage["slices"]
    custody = custody_report["historical_slices"]
    require(type(rows) is list and len(rows) == len(pins) == len(custody),
            "native coverage slice inventory mismatch")
    cursor = review.time_ns(value["from"])
    total = 0
    for row, pin, signed in zip(rows, pins, custody):
        row = review.fields(row, SLICE_FIELDS)
        for key, signed_key in (("rule_sha256", "historical_rule_sha256"),
                                ("declaration_sha256", "archive_declaration_sha256"),
                                ("response_sha256", "response_sha256")):
            require(row[key] == pin[key] == signed[signed_key],
                    "native coverage uses different signed archive bytes")
        start, stop = (review.time_ns(row[key]) for key in ("from", "until_exclusive"))
        first, last = (review.time_ns(row[key]) for key in
                       ("first_observation_at", "last_observation_at"))
        require(start == cursor == review.time_ns(signed["declared_effective_from"])
                and stop == review.time_ns(signed["declared_effective_until_exclusive"])
                and start <= first <= last < stop
                and signed["selected_spot_scope_matches"] is True,
                "native slice differs from signed interval or observation bounds")
        n = review.integer(row["event_count"], 1, MAX_EVENT_COUNT)
        require(n != 1 or first == last, "single-event bounds differ")
        total += n
        require(total <= count, "native slice count exceeds selected export")
        cursor = stop
    require(total == count and cursor == review.time_ns(value["until_exclusive"]),
            "native slice counts or interval do not cover the selection")
    return value


def private_file(path, raw):
    with path.open("xb") as stream:
        stream.write(raw)
    path.chmod(0o400)


def snapshot_archives(root, source, base):
    target = root / "archives"
    target.mkdir(mode=0o700)
    for i, entry in enumerate(base["historical"]["slices"]):
        name = f"{i:03d}"
        folder = target / name
        folder.mkdir(mode=0o700)
        for field, maximum in COPY_INPUTS:
            filename = evidence.ARCHIVE_FILES[field]
            # Reopen by exact signed byte commitment; a different archive
            # cannot be substituted after the signed-custody review.
            with audit.pinned_regular(source / name / filename, maximum,
                                      entry[field + "_sha256"]) as (raw, _):
                private_file(folder / filename, raw)
    return target


def native_coverage(args, spec, base, selected_coverage, manifest, events):
    with tempfile.TemporaryDirectory(prefix="apexes-context-observation-") as temp:
        root = Path(temp)
        verifier = root / "coverage-verifier"
        archive.snapshot_verifier(args.coverage_verifier, spec["coverage_verifier_sha256"],
                                  verifier)
        selection_raw = audit.canonical(selected_coverage)
        paths = [root / name for name in ("selection.json", "manifest.json", "events.json")]
        for path, raw in zip(paths, (selection_raw, manifest, events)):
            private_file(path, raw)
        archived = snapshot_archives(root, Path(args.archives), base)
        output = root / "coverage.json"
        with output.open("xb") as stream:
            result = subprocess.run(
                [str(verifier), str(paths[0]), review.digest(selection_raw),
                 str(paths[1]), str(paths[2]), str(archived)],
                cwd=root, env={"PATH": os.defpath, "LC_ALL": "C"},
                stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.DEVNULL,
                timeout=120, check=False)
        require(result.returncode == 0, "native observation coverage refused")
        with output.open("rb") as stream:
            return audit.parse(stream.read(MAX_RECEIPT + 1), MAX_RECEIPT)


def verify(args):
    with ExitStack() as stack:
        raw = stack.enter_context(audit.pinned_regular(
            args.selection, MAX_SELECTION, args.selection_sha256))[0]
        spec = selected(raw, args.selection_sha256)
        base_pin = spec["evidence_selection_sha256"]
        base_raw = stack.enter_context(audit.pinned_regular(
            args.evidence_selection, evidence.MAX_SELECTION, base_pin))[0]
        base = evidence.selected(base_raw, base_pin)
        spot_raw = stack.enter_context(audit.pinned_regular(
            Path(args.capture) / "spot-selection.json", review.MAX_SELECTION,
            base["current"]["spot_selection_sha256"]))[0]
        scope = evidence.scope_from_selection(spot_raw)
        chosen = coverage_selection(spec, base, scope)
        manifest = stack.enter_context(audit.pinned_regular(args.manifest, MAX_MANIFEST))[0]
        summary = selected_manifest(manifest, spec["manifest_sha256"])
        events = stack.enter_context(audit.pinned_regular(
            args.events, MAX_EVENTS, spec["events_sha256"]))[0]
        custody = evidence.verify(argparse.Namespace(
            selection=args.evidence_selection, selection_sha256=base_pin,
            capture=args.capture, archives=args.archives, verifier=args.archive_verifier))
        receipt = validate_receipt(
            native_coverage(args, spec, base, chosen, manifest, events), chosen, summary, custody)
        # Keep the legacy broad claim false: selected export coverage is a
        # narrower result, not upstream historical event coverage.
        return {
            "schema_version": 1,
            "kind": "selected_f0403_observation_evidence_review",
            "selection_sha256": args.selection_sha256,
            "selected_revision": base["revision"],
            "evidence_selection_sha256": base_pin,
            "evidence_review_sha256": review.digest(audit.canonical(custody)),
            "coverage_verifier_sha256": spec["coverage_verifier_sha256"],
            "native_coverage_selection_sha256": review.digest(audit.canonical(chosen)),
            "native_coverage_receipt_sha256": review.digest(audit.canonical(receipt)),
            "selected_observation_rule_coverage_verified": True,
            "same_signed_archive_partition_verified": True,
            "selected_manifest_counts_match": True,
            "evidence": custody,
            "coverage": receipt,
            **dict.fromkeys((*evidence.NEGATIVE, *NEGATIVE), False),
        }


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "evidence-selection", "capture", "archives",
                 "archive-verifier", "coverage-verifier", "manifest", "events"):
        p.add_argument("--" + name, type=Path, required=True)
    p.add_argument("--selection-sha256", required=True)
    p.add_argument("--output", type=Path)
    return p


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        result = verify(args)
        raw = audit.canonical(result)
        if args.output is not None:
            destination = args.output.resolve()
            for root in (args.capture, args.archives):
                require(not destination.is_relative_to(root.resolve()),
                        "report must be outside retained evidence")
            audit.write_exclusive(args.output, raw)
    except (ValueError, OSError, RuntimeError, KeyError, TypeError, OverflowError,
            RecursionError, UnicodeError, subprocess.SubprocessError):
        print("Selected F04.03 observation evidence refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(raw)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
