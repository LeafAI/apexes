#!/usr/bin/env python3
"""Read-only process-attributed finite native shadow result verification."""
import argparse
from contextlib import ExitStack
from decimal import Decimal
import json
import os
from pathlib import Path
import secrets
import sqlite3
import stat
import sys

import canary_audit as audit
import canary_cohort_executor as cohort
import canary_health as health
import canary_release as policy
import collect_bound_canary_health as bound

LIMIT = 8 * 1024 * 1024
RECEIPT_LIMIT = 16384
require = audit.require
digest = bound.digest
RECEIPT_FIELDS = (
    "version", "binding", "config_sha256", "strategy_sha256", "observations",
    "simulated_fills", "report_sha256", "shadow_only", "orders_disabled",
    "deployment_authorized", "live_ready",
)
NOT_READY = {
    "status": "not_ready", "managed": False, "ready": False, "halted": False,
    "health_state": None, "reconciled": False, "feed_fresh": False,
}


def parse_report(raw):
    # Report performance fields contain finite decimal numbers. Keep integer
    # counts exact and reject duplicates and nonfinite JSON constants.
    def unique(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, "duplicate report key")
            result[key] = value
        return result

    def refuse(_value):
        raise ValueError("nonfinite report number")

    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique,
                      parse_float=Decimal, parse_constant=refuse)


def private_file(info):
    require(info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) == 0o600,
            "private native shadow result required")


def selected_config(raw, port, token):
    config = audit.parse(raw, LIMIT)
    bound.exact(config, (
        "version", "health_port", "viewer_token_sha256", "strategy_source",
        "strategy_sha256", "instruments", "initial_balances", "maker_bps",
        "taker_bps", "events",
    ))
    require(type(config["version"]) is int and config["version"] == 1
            and type(config["health_port"]) is int and config["health_port"] == port,
            "selected native configuration differs")
    require(type(token) is str and 16 <= len(token) <= health.TOKEN_LIMIT
            and all(33 <= ord(c) <= 126 for c in token), "invalid viewer token")
    require(audit.sha(config["viewer_token_sha256"]) == digest(token.encode("ascii")),
            "viewer does not match selected configuration")
    require(type(config["strategy_source"]) is str and
            audit.sha(config["strategy_sha256"]) == digest(config["strategy_source"].encode()),
            "selected strategy digest differs")
    require(type(config["events"]) is list and len(config["events"]) > 0,
            "invalid finite event selection")
    return config


def validate_receipt(raw, binding, config):
    receipt = audit.parse(raw, RECEIPT_LIMIT)
    bound.exact(receipt, RECEIPT_FIELDS)
    expected_binding = {name: binding.entry[name] for name in
                        ("release_id", "fence", "workload_id")}
    actual_binding = receipt["binding"]
    bound.exact(actual_binding, expected_binding)
    require(type(actual_binding["fence"]) is int and actual_binding == expected_binding,
            "receipt does not bind selected process fence")
    require(type(receipt["version"]) is int and receipt["version"] == 1
            and receipt["config_sha256"] == binding.policy["candidate"]["config_sha256"]
            and receipt["strategy_sha256"] == config["strategy_sha256"],
            "receipt does not bind selected configuration and strategy")
    audit.sha(receipt["report_sha256"])
    require(type(receipt["observations"]) is int
            and receipt["observations"] == len(config["events"])
            and type(receipt["simulated_fills"]) is int and receipt["simulated_fills"] >= 0,
            "receipt counts differ from finite selection")
    require(receipt["shadow_only"] is True and receipt["orders_disabled"] is True
            and receipt["deployment_authorized"] is False and receipt["live_ready"] is False,
            "native shadow authority escalation")
    return receipt


def check_report(raw, receipt):
    require(digest(raw) == receipt["report_sha256"], "report digest differs")
    report = parse_report(raw)
    require(type(report) is dict and type(report.get("trades")) is list
            and len(report["trades"]) == receipt["simulated_fills"]
            and type(report.get("simulated_execution")) is dict,
            "report does not match simulated result count")


def directory_key(path, binding):
    # Bind the intended private work directory to the actual process cwd.
    # Never discover arbitrary output paths from an untrusted response.
    before = path.lstat()
    require(stat.S_ISDIR(before.st_mode) and before.st_uid == os.geteuid()
            and before.st_mode & 0o077 == 0, "private workload directory required")
    key = cohort.directory_identity(before)
    actual = Path(f"/proc/{binding.pid}/cwd").stat()
    require(key == cohort.directory_identity(actual), "candidate work directory differs")
    return key


def read_endpoint(binding, token, path, status_expected):
    status, headers, raw, _ = bound.attributed_request(binding, token, path)
    require(status == status_expected
            and headers.get("content-type", "").split(";", 1)[0].strip() == "application/json"
            and headers.get("cache-control") == "no-store",
            "native endpoint response refused")
    return raw


def challenges(binding, token):
    incorrect = secrets.token_hex(32)
    require(incorrect != token, "invalid challenge")
    for path in ("/canary/healthz", "/canary/shadow-receipt"):
        for credential in (None, incorrect):
            status, _, _, _ = bound.attributed_request(binding, credential, path)
            require(status in (401, 403), "native endpoint failed authentication challenge")


def check_health(raw):
    body = audit.parse(raw, RECEIPT_LIMIT)
    bound.exact(body, NOT_READY)
    require(body == NOT_READY and all(
        type(body[key]) is bool for key in
        ("managed", "ready", "halted", "reconciled", "feed_fresh")),
        "finite shadow must remain explicitly not ready")


def collect(binding, work_root, token):
    binding.check(complete=True)
    selected = binding.selected
    work_root = cohort.private_directory(work_root)
    work_cohort = cohort.private_directory(work_root / selected["cohort_id"])
    _, _, workdir = cohort.workload_paths(binding.path.parent, work_cohort, selected["workload_id"])
    workdir = cohort.private_directory(workdir)
    key = directory_key(workdir, binding)
    config_pin = binding.policy["candidate"]["config_sha256"]
    with ExitStack() as stack:
        config_raw, _ = stack.enter_context(audit.pinned_regular(binding.config, LIMIT, config_pin))
        config = selected_config(config_raw, selected["port"], token)
        receipt_raw, receipt_info = stack.enter_context(audit.pinned_regular(
            workdir / "shadow-receipt.json", RECEIPT_LIMIT))
        private_file(receipt_info)
        receipt = validate_receipt(receipt_raw, binding, config)
        report_raw, report_info = stack.enter_context(audit.pinned_regular(
            workdir / "shadow-report.json", LIMIT, receipt["report_sha256"]))
        private_file(report_info)
        check_report(report_raw, receipt)
        # Compare the authenticated endpoint's typed projection against the
        # retained local receipt. JSON key order may differ from the Rust
        # struct serialization; retain separate byte commitments.
        challenges(binding, token)
        health_raw = read_endpoint(binding, token, "/canary/healthz", 503)
        check_health(health_raw)
        endpoint_raw = read_endpoint(binding, token, "/canary/shadow-receipt", 200)
        require(validate_receipt(endpoint_raw, binding, config) == receipt,
                "served and retained receipts differ")
        challenges(binding, token)
        health_again = read_endpoint(binding, token, "/canary/healthz", 503)
        check_health(health_again)
        require(health_again == health_raw, "finite shadow health bytes changed")
        endpoint_again = read_endpoint(binding, token, "/canary/shadow-receipt", 200)
        require(endpoint_again == endpoint_raw, "finite shadow receipt bytes changed")
        require(directory_key(workdir, binding) == key, "candidate work directory changed")
        binding.check(complete=True)

    # Do not emit a result until descriptor and parent identity guards close.
    return {
        "schema_version": 1, "kind": "local_bound_native_shadow_result",
        "cohort_id": selected["cohort_id"], "cohort_sha256": selected["cohort_sha256"],
        "generation": binding.receipt["generation"],
        "policy_state_sha256": binding.receipt["policy_state_sha256"],
        "workload_id": selected["workload_id"], "release_id": binding.entry["release_id"],
        "pid": binding.pid, "process_start": binding.entry["process_start"],
        "fence": binding.entry["fence"], "boot_id": selected["boot_id"],
        "artifact_sha256": binding.policy["candidate"]["artifact_sha256"],
        "config_sha256": config_pin, "strategy_sha256": config["strategy_sha256"],
        "retained_receipt_sha256": digest(receipt_raw),
        "served_receipt_sha256": digest(endpoint_raw),
        "report_sha256": receipt["report_sha256"], "health_sha256": digest(health_raw),
        "observations": receipt["observations"], "simulated_fills": receipt["simulated_fills"],
        "process_attributed": True, "receipt_matches_retained": True,
        "auth_challenges_refused": True, "shadow_only": True,
        "orders_disabled": True, "live_ready": False, "whole_cohort_coverage": False,
        "deployment_authorized": False, "execution_authorized": False,
        "external_custody_attested": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "state-root", "work-root", "artifact-root",
                 "database", "genesis-release", "token-file"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--selection-sha256", required=True)
    args = parser.parse_args()
    try:
        with audit.pinned_regular(args.selection, bound.MAX_SELECTION,
                                  args.selection_sha256) as (raw, _):
            selected = bound.selection(raw)
            binding = bound.Binding(selected, args.state_root, args.artifact_root,
                                    args.database, policy.read_document(args.genesis_release))
            result = collect(binding, args.work_root, health.read_token(args.token_file))
            result["selection_sha256"] = digest(raw)
        sys.stdout.buffer.write(audit.canonical(result))
        return 0
    except (ValueError, TypeError, KeyError, OSError, RuntimeError, sqlite3.Error,
            OverflowError, ArithmeticError, RecursionError):
        print("Bound native shadow result refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
