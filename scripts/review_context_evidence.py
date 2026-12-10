#!/usr/bin/env python3
"""Replay a pinned F04.03 evidence selection without upgrading source claims."""
import argparse
from contextlib import ExitStack
from pathlib import Path
import stat
import subprocess
import sys

import attest_historical_rule_source as archive
import canary_audit as audit
import review_context_capture_bundle as bundle
import review_context_qualification as review

MAX_SELECTION = 64 * 1024
MAX_SLICES = 32
ROOT_FIELDS = {"schema_version", "kind", "revision", "current", "historical"}
CURRENT_FIELDS = {"capture_sha256", "binary_sha256", "spot_selection_sha256",
                  "usdm_selection_sha256"}
HISTORY_FIELDS = {"from", "until_exclusive", "verifier_sha256", "slices"}
SLICE_FIELDS = {"selection_sha256", "declaration_sha256", "response_sha256",
                "rule_sha256", "collector_key_sha256", "reviewer_key_sha256",
                "custody_reference"}
ARCHIVE_FILES = {"selection": "selection.json", "declaration": "declaration.json",
                 "response": "response.json", "collector_public_key": "collector.pub",
                 "collector_signature": "collector.sig", "reviewer_public_key": "reviewer.pub",
                 "reviewer_signature": "reviewer.sig"}
NEGATIVE = ("actual_production_session_qualified", "local_capital_reconciliation_verified",
            "exchange_origin_independently_authenticated", "historical_archive_authenticated",
            "publication_time_authenticated", "effective_interval_continuity_verified",
            "historical_event_coverage_verified", "independent_operators_verified",
            "verifier_build_provenance_verified", "ci_results_independently_verified",
            "feature_closure_authorized", "trading_authorization")

require = audit.require


def selected(raw, pin):
    require(review.digest(raw) == audit.sha(pin), "selection digest mismatch")
    spec = review.fields(audit.parse(raw, MAX_SELECTION), ROOT_FIELDS)
    require(type(spec["schema_version"]) is int and spec["schema_version"] == 1
            and spec["kind"] == "selected_f0403_context_evidence", "invalid selection kind")
    review.revision(spec["revision"])
    current = review.fields(spec["current"], CURRENT_FIELDS)
    for value in current.values():
        audit.sha(value)
    require(current["spot_selection_sha256"] != current["usdm_selection_sha256"],
            "product selection pins must differ")
    history = review.fields(spec["historical"], HISTORY_FIELDS)
    start, end = (review.time_ns(history[k]) for k in ("from", "until_exclusive"))
    require(start < end, "invalid selected historical interval")
    audit.sha(history["verifier_sha256"])
    slices = history["slices"]
    require(type(slices) is list and 0 < len(slices) <= MAX_SLICES, "invalid archive slice count")
    commitments = set()
    for entry in slices:
        entry = review.fields(entry, SLICE_FIELDS)
        for field in SLICE_FIELDS - {"custody_reference"}:
            audit.sha(entry[field])
        archive.reference(entry["custody_reference"])
        require(entry["collector_key_sha256"] != entry["reviewer_key_sha256"],
                "archive roles must differ")
        commitment = entry["rule_sha256"]
        require(commitment not in commitments, "duplicate historical rule commitment")
        commitments.add(commitment)
    return spec


def root_identity(path):
    info = path.lstat()
    require(stat.S_ISDIR(info.st_mode), "expected directory, not symlink")
    return audit.file_identity(info)


def check_inventory(root, expected):
    before = root_identity(root)
    require({p.name for p in root.iterdir()} == expected, "unexpected evidence inventory")
    return before


def archive_args(entry, root, verifier, verifier_pin):
    return argparse.Namespace(
        **entry, **{key: root / name for key, name in ARCHIVE_FILES.items()},
        verifier=verifier, verifier_sha256=verifier_pin, output=None)


def scope_from_selection(raw):
    instrument = audit.parse(raw, review.MAX_SELECTION)["instrument"]
    return (instrument["symbol"], instrument["base_currency"], instrument["quote_currency"])


def review_archive(entry, root, verifier, verifier_pin, spot_scope, current_hashes, cursor, end):
    before = check_inventory(root, set(ARCHIVE_FILES.values()))
    # Reject known current response bytes before invoking the trusted verifier.
    require(entry["response_sha256"] not in current_hashes,
            "current exchange response cannot be reused as historical archive")
    args = archive_args(entry, root, verifier, verifier_pin)
    result = archive.verify(args)
    receipt = result["native_receipt"]
    require(result["native_rule_comparison_verified"] is True
            and result["collector_signature_verified"] is True
            and result["reviewer_signature_verified"] is True
            and result["distinct_key_pins_verified"] is True, "archive verification incomplete")
    rows = receipt["selected_symbols"]
    matching = [r for r in rows if r.get("symbol") == spot_scope[0]]
    require(len(matching) == 1 and
            (matching[0].get("base_asset"), matching[0].get("quote_asset")) == spot_scope[1:],
            "archive scope does not contain selected Spot pair")
    start, stop = (review.time_ns(receipt[k]) for k in
                   ("declared_effective_from", "declared_effective_until_exclusive"))
    published = review.time_ns(receipt["declared_published_at"])
    captured = review.time_ns(receipt["declared_capture_at"])
    require(start == cursor and start < stop <= end and published <= captured <= start,
            "declared archive interval gap, overlap, order or publication mismatch")
    require(before == root_identity(root)
            and {p.name for p in root.iterdir()} == set(ARCHIVE_FILES.values()),
            "archive directory changed during verification")
    return {
        "historical_rule_sha256": entry["rule_sha256"],
        "selection_sha256": entry["selection_sha256"],
        "archive_declaration_sha256": entry["declaration_sha256"],
        "response_sha256": entry["response_sha256"],
        "custody_reference": entry["custody_reference"],
        "source_id": receipt["source_id"],
        "declared_effective_from": receipt["declared_effective_from"],
        "declared_effective_until_exclusive": receipt["declared_effective_until_exclusive"],
        "native_receipt_sha256": review.digest(audit.canonical(receipt)),
        "custody_review_sha256": review.digest(audit.canonical(result)),
        "collector_key_sha256": entry["collector_key_sha256"],
        "reviewer_key_sha256": entry["reviewer_key_sha256"],
        "selected_spot_scope_matches": True,
    }, stop


def verify(args):
    current_root = Path(args.capture).absolute()
    history_root = Path(args.archives).absolute()
    require(current_root.resolve() != history_root.resolve(), "separate evidence directories required")
    with ExitStack() as stack:
        raw = stack.enter_context(audit.pinned_regular(
            args.selection, MAX_SELECTION, args.selection_sha256))[0]
        spec = selected(raw, args.selection_sha256)
        current = spec["current"]
        history = spec["historical"]
        # Preserve the exact independently pinned Spot scope throughout
        # current and historical review, not just its display symbol.
        spot_raw = stack.enter_context(audit.pinned_regular(
            current_root / "spot-selection.json", review.MAX_SELECTION,
            current["spot_selection_sha256"]))[0]
        spot_scope = scope_from_selection(spot_raw)
        current_report = bundle.review_bundle(argparse.Namespace(
            capture=current_root, revision=spec["revision"], **current,
            require_capital_views=True,
            require_source_windows=getattr(args, "require_source_windows", False)))
        require(current_report["both_selected_source_claims_complete"] is True
                and current_report["both_strategy_capital_view_claims_complete"] is True,
                "current service pair must be complete")
        start, end = (review.time_ns(history[k]) for k in ("from", "until_exclusive"))
        require(end <= review.time_ns(current_report["spot"]["started_at"])
                and end <= review.time_ns(current_report["usdm"]["started_at"]),
                "selected historical interval must precede current observations")
        current_hashes = {current_report[p]["current_rule_response_sha256"]
                          for p in ("spot", "usdm")}
        inventory = {f"{i:03d}" for i in range(len(history["slices"]))}
        before = check_inventory(history_root, inventory)
        cursor = start
        reports = []
        for i, entry in enumerate(history["slices"]):
            result, cursor = review_archive(
                entry, history_root / f"{i:03d}", args.verifier, history["verifier_sha256"],
                spot_scope, current_hashes, cursor, end)
            reports.append(result)
        require(cursor == end, "declared historical interval not fully covered")
        require(before == root_identity(history_root)
                and {p.name for p in history_root.iterdir()} == inventory,
                "historical inventory changed during verification")
        # Recheck current evidence after archive verification; do not
        # combine a changed current bundle with earlier review results.
        reread = bundle.review_bundle(argparse.Namespace(
            capture=current_root, revision=spec["revision"], **current,
            require_capital_views=True,
            require_source_windows=getattr(args, "require_source_windows", False)))
        require(reread == current_report, "current evidence changed during archive review")
        report = {
            "schema_version": 1,
            "kind": "selected_f0403_context_evidence_review",
            "selection_sha256": args.selection_sha256,
            "selected_revision": spec["revision"],
            "current_review_sha256": review.digest(audit.canonical(current_report)),
            "current": current_report,
            "historical_verifier_sha256": history["verifier_sha256"],
            "selected_historical_from": history["from"],
            "selected_historical_until_exclusive": history["until_exclusive"],
            "historical_spot_symbol": spot_scope[0],
            "historical_slices": reports,
            "declared_interval_partition_verified": True,
            "selected_historical_native_rule_comparisons_verified": True,
            "selected_historical_dual_key_signatures_verified": True,
            "complete_selected_evidence_package_verified": True,
            **dict.fromkeys(NEGATIVE, False),
        }
    return report


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "capture", "archives", "verifier"):
        p.add_argument("--" + name, type=Path, required=True)
    p.add_argument("--selection-sha256", required=True)
    p.add_argument("--require-source-windows", action="store_true")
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
        print("Selected F04.03 evidence package refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(raw)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
