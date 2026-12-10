#!/usr/bin/env python3
"""Offline review of independently pinned paired operator capture evidence.

No native executable is run; the recorded executable pin is checked
against the independently selected value, not authenticated as a build.
"""
import argparse
from contextlib import ExitStack
from pathlib import Path
import stat
import sys

import canary_audit as audit
import capture_live_context_pair as capture
import review_context_qualification as review

MAX_CAPTURE = 32 * 1024
MANIFEST_FIELDS = {
    "schema_version", "kind", "selected_revision", "selected_binary_sha256",
    "spot", "usdm", "both_receipts_retained", "both_selected_source_claims_complete",
    "both_strategy_capital_view_claims_complete", "local_capital_reconciliation_verified",
    "independent_current_rule_review_completed", *capture.LIMITS,
}
ATTEMPT_FIELDS = {
    "product", "selection_sha256", "started_at", "finished_at", "native_exit_code",
    "outcome", "receipt_sha256", "rule_response_sha256",
    "selected_source_claim_complete", "strategy_capital_view_claim_complete",
    "receipt_schema_version",
}
FILES = {
    "selection": ("selection.json", review.MAX_SELECTION, "selection_sha256"),
    "receipt": ("receipt.json", review.MAX_RECEIPT, "receipt_sha256"),
    "rules": ("current-exchange-info.json", review.MAX_RULE_RESPONSE, "rule_response_sha256"),
}
INVENTORY = {"capture.json"} | {
    f"{prefix}-{suffix}" for prefix, _ in capture.PRODUCTS
    for suffix, _, _ in FILES.values()
}


def directory_identity(root):
    info = root.lstat()
    audit.require(stat.S_ISDIR(info.st_mode), "capture root must be a directory")
    return audit.file_identity(info)


def review_attempt(stack, root, prefix, product, entry, selection_pin):
    entry = review.fields(entry, ATTEMPT_FIELDS)
    audit.require(entry["product"] == product
                  and entry["selection_sha256"] == audit.sha(selection_pin),
                  "attempt scope or independent selection mismatch")
    started, finished = (review.time_ns(entry[k]) for k in ("started_at", "finished_at"))
    audit.require(started <= finished, "reversed operator attempt interval")
    code = entry["native_exit_code"]
    audit.require(type(code) is int and code in (0, 2)
                  and entry["outcome"] == ("complete_claim" if code == 0 else "partial_claim"),
                  "attempt is not a retained native observation")
    evidence = {}
    for name, (suffix, maximum, pin_field) in FILES.items():
        pin = audit.sha(entry[pin_field])
        evidence[name] = stack.enter_context(audit.pinned_regular(
            root / f"{prefix}-{suffix}", maximum, pin))[0]
    checked = review.review_one(product, evidence["selection"], evidence["receipt"],
                                code, evidence["rules"])
    envelope = audit.parse(evidence["receipt"], review.MAX_RECEIPT)
    audit.require(started <= review.time_ns(envelope["current_rules"]["requested_at"])
                  <= review.time_ns(checked["started_at"])
                  <= review.time_ns(checked["finished_at"]) <= finished,
                  "native observation outside operator attempt interval")
    audit.require(type(entry["receipt_schema_version"]) is int
                  and entry["receipt_schema_version"] == checked["receipt_schema_version"],
                  "recorded receipt schema mismatch")
    for key in ("selected_source_claim_complete", "strategy_capital_view_claim_complete"):
        audit.require(entry[key] is checked[key], "recorded source claim contradicts receipt")
    return checked, started, finished


def review_bundle(args):
    root = Path(args.capture).absolute()
    revision = review.revision(args.revision)
    binary = audit.sha(args.binary_sha256)
    capture_pin = audit.sha(args.capture_sha256)
    pins = {"spot": audit.sha(args.spot_selection_sha256),
            "usdm": audit.sha(args.usdm_selection_sha256)}
    audit.require(pins["spot"] != pins["usdm"], "independent product pins must differ")
    before = directory_identity(root)
    audit.require({p.name for p in root.iterdir()} == INVENTORY,
                  "capture directory must contain exactly the complete retained pair")
    with ExitStack() as stack:
        raw, _ = stack.enter_context(audit.pinned_regular(
            root / "capture.json", MAX_CAPTURE, capture_pin))
        manifest = review.fields(audit.parse(raw, MAX_CAPTURE), MANIFEST_FIELDS)
        audit.require(raw == audit.canonical(manifest), "noncanonical capture manifest")
        audit.require(type(manifest["schema_version"]) is int and manifest["schema_version"] == 1
                      and manifest["kind"] == "selected_live_context_pair_capture"
                      and manifest["selected_revision"] == revision
                      and manifest["selected_binary_sha256"] == binary,
                      "capture schema, revision or executable pin mismatch")
        audit.require(all(manifest[k] is False for k in (
            *capture.LIMITS, "local_capital_reconciliation_verified",
            "independent_current_rule_review_completed")), "capture overclaims qualification")
        audit.require(manifest["both_receipts_retained"] is True, "capture lacks retained pair")
        spot, spot_start, spot_end = review_attempt(
            stack, root, "spot", "Spot", manifest["spot"], pins["spot"])
        usdm, usdm_start, usdm_end = review_attempt(
            stack, root, "usdm", "Perpetual", manifest["usdm"], pins["usdm"])
        audit.require(spot_start <= spot_end <= usdm_start <= usdm_end,
                      "operator attempts overlap or are reordered")
        audit.require(spot["receipt_sha256"] != usdm["receipt_sha256"]
                      and spot["current_rule_response_sha256"] != usdm["current_rule_response_sha256"],
                      "product evidence must be distinct")
        both_complete = all(r["selected_source_claim_complete"] for r in (spot, usdm))
        both_capital = all(r["strategy_capital_view_claim_complete"] for r in (spot, usdm))
        audit.require(manifest["both_selected_source_claims_complete"] is both_complete
                      and manifest["both_strategy_capital_view_claims_complete"] is both_capital,
                      "paired capture summary contradicts receipts")
        audit.require(not getattr(args, "require_source_windows", False)
                      or all(r["receipt_schema_version"] == 3 for r in (spot, usdm)),
                      "both products require schema-3 acquisition windows")
        audit.require(not args.require_capital_views or both_capital,
                      "both products require strategy capital claims")
        audit.require(before == directory_identity(root)
                      and {p.name for p in root.iterdir()} == INVENTORY,
                      "capture directory changed during review")
        result = {
            "schema_version": 1,
            "kind": "independently_selected_live_context_capture_bundle_review",
            "capture_sha256": capture_pin,
            "selected_revision": revision,
            "selected_binary_sha256": binary,
            "spot": spot,
            "usdm": usdm,
            "retained_capture_consistency_verified": True,
            "both_current_modeled_rule_comparisons_verified": True,
            "both_selected_source_claims_complete": both_complete,
            "both_strategy_capital_view_claims_complete": both_capital,
            "local_capital_reconciliation_verified": False,
            "reported_native_process_exits_independently_verified": False,
            "runtime_revision_independently_verified": False,
            "capture_host_independently_authenticated": False,
            **capture.LIMITS,
        }
    audit.require(before == directory_identity(root), "capture directory changed during review")
    return result


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--capture", type=Path, required=True)
    p.add_argument("--capture-sha256", required=True)
    p.add_argument("--revision", required=True)
    p.add_argument("--binary-sha256", required=True)
    for prefix, _ in capture.PRODUCTS:
        p.add_argument(f"--{prefix}-selection-sha256", required=True)
    p.add_argument("--require-capital-views", action="store_true")
    p.add_argument("--require-source-windows", action="store_true")
    p.add_argument("--output", type=Path)
    return p


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        result = review_bundle(args)
        raw = audit.canonical(result)
        if args.output is not None:
            output = args.output.absolute()
            audit.require(output.parent.resolve() != args.capture.resolve(),
                          "review output must be outside retained capture")
            audit.write_exclusive(output, raw)
    except (OSError, ValueError, KeyError, TypeError, OverflowError, RecursionError, UnicodeError):
        print("Selected capture bundle review refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(raw)
    return 0 if result["both_selected_source_claims_complete"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
