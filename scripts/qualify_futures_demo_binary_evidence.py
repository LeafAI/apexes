#!/usr/bin/env python3
"""Exercise the real compiled operator and independent evidence reviewer offline.

The only execute invocations use an intentionally invalid loopback database
port and invented credentials. No successful lease, venue connection or
exchange order is possible in the intended path. No endpoint override.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile

import bundle_futures_demo_evidence as bundle
import bundle_futures_demo_setup as setup_bundle
import review_futures_demo_operator as reviewer
import review_futures_demo_setup as setup

PRODUCT = "binance-usdm-demo"
KEY = "SyntheticDemoCredentialNeverReal"
SECRET = "SyntheticDemoSecretNeverReal"
TOKEN = "SyntheticRelayTokenNeverReal0123456789"
PASSWORD = "synthetic_password"
SOURCE = b"function on_market_event(event, ctx) { return []; }"
MAX_OUTPUT = 256 * 1024
TIMEOUT = 25


class Refusal(RuntimeError):
    """A real executable qualification assertion failed."""


def require(condition, message):
    if not condition:
        raise Refusal(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def fixture(directory):
    source = directory / "fixture source.drift"
    source.write_bytes(SOURCE)
    config = directory / "fixture plan.json"
    value = {
        "product": PRODUCT, "strategy_path": source.name,
        "source_sha256": sha(SOURCE),
        "parameters": {"period": "2.00", "size": "0.010"},
        "symbol": "BTCUSDT", "leverage": 2, "margin_mode": "isolated",
        "minimum_available_usdt": "100.00", "max_order_notional_usdt": "50.00",
        "max_position_notional_usdt": "100.00", "fee_reserve_rate": "0.010",
        "credential_sha256": sha(f"{PRODUCT}:{KEY}".encode()),
        "migration_database_sha256": "b" * 64, "runtime_database_sha256": "c" * 64,
    }
    config.write_text(json.dumps(value), encoding="utf-8")
    return config, value


def run(binary, directory, arguments, expected, env=None):
    # File-backed streams avoid retaining unbounded pipes in memory.
    with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        process = subprocess.run(
            [str(binary), *arguments], cwd=directory,
            env={"HOME": str(directory), "RUST_BACKTRACE": "0", **(env or {})},
            stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr,
            timeout=TIMEOUT, check=False,
        )
        stdout.seek(0)
        stderr.seek(0)
        out, err = stdout.read(MAX_OUTPUT + 1), stderr.read(MAX_OUTPUT + 1)
    require(len(out) <= MAX_OUTPUT and len(err) <= MAX_OUTPUT, "operator output size")
    require(process.returncode == expected, "unexpected operator exit status")
    for secret in (KEY, SECRET, TOKEN, PASSWORD):
        require(secret.encode() not in out and secret.encode() not in err,
                "operator exposed synthetic secret")
    return out, err, process.returncode


def flags(config, plan, plan_digest, source, policy, port):
    selected = [
        str(config), "--confirm-product", PRODUCT,
        "--confirm-owner-sha256", plan["owner_sha256"],
        "--confirm-runtime-db-sha256", plan["runtime_database_sha256"],
        "--confirm-plan-sha256", plan_digest, "--duration-seconds", "10",
        "--drain-seconds", "5", "--max-orders", "1",
        "--max-market-events", "10", "--market-source", source,
        "--drain-policy", policy,
    ]
    if port is not None:
        selected += ["--relay-port", str(port)]
    return selected


def bundle_selection(directory, plan_bytes, report_bytes, observed, source, policy, port):
    plan = directory / "retained-plan.stdout"
    report = directory / "retained-report.stdout"
    plan.write_bytes(plan_bytes)
    report.write_bytes(report_bytes)
    args = argparse.Namespace(
        plan=plan, plan_sha256=sha(plan_bytes), report=report,
        report_sha256=sha(report_bytes), report_missing=False,
        observed_exit_code=observed, duration_seconds=10, drain_seconds=5,
        max_orders=1, max_market_events=10, market_source=source,
        drain_policy=policy, relay_port=port, output=directory / "bundle",
    )
    result = bundle.capture(args)
    require(result["local_evidence_status"] == "local_consistent", "real report review refused")
    require(result["operator_inspection_required"] is True, "unknown owner inspection missing")
    args.bundle = args.output
    args.manifest_sha256 = result["manifest_sha256"]
    require(bundle.verify(args) == result, "independent real report bundle mismatch")
    manifest = reviewer.load_pinned(args.output / bundle.MANIFEST, args.manifest_sha256)
    require(manifest["local_review"]["startup_ownership_claim_as_reported"] == "unknown",
            "unknown real ownership claim was lost")
    require(manifest["observed_exit_code"] == observed == 1, "observed status mismatch")
    require(manifest["local_review"]["local_outcome"] == "local_ownership_unknown",
            "real startup refusal classification")
    for authority in ("authenticated_demo_qualification_claimed",
                      "ownership_release_authorized", "automatic_restart_allowed"):
        require(manifest[authority] is False and result[authority] is False,
                "forbidden authority in real report evidence")
    require((args.output / bundle.PLAN).read_bytes() == plan_bytes and
            (args.output / bundle.REPORT).read_bytes() == report_bytes,
            "real bytes rewritten")
    return result["manifest_sha256"]


def review_setup(directory, action, plan, plan_bytes, receipt, observed, source=None,
                 policy=None, port=None):
    args = argparse.Namespace(
        action=action, product=PRODUCT, plan_sha256=sha(plan_bytes),
        owner_sha256=plan["owner_sha256"],
        runtime_database_sha256=plan["runtime_database_sha256"],
        migration_database_sha256=(plan["migration_database_sha256"]
                                   if action == "provision" else None),
        receipt_sha256=sha(receipt), receipt_missing=False, observed_exit_code=observed,
        duration_seconds=10 if source else None, drain_seconds=5 if source else None,
        max_orders=1 if source else None, max_market_events=10 if source else None,
        market_source=source, drain_policy=policy, relay_port=port,
    )
    evidence = setup.summarize(args, plan_bytes, receipt)
    require(evidence["local_evidence_status"] ==
            ("local_consistent" if observed == 0 else "process_failed"),
            "real non-execution evidence classification")
    require(evidence["inspect_original_owner_required"] ==
            (action in setup.SETUP and observed != 0), "setup inspection mismatch")
    for field in setup.AUTHORITY | {"runtime_ownership_reserved",
                                    "database_state_independently_verified",
                                    "exchange_state_independently_verified"}:
        require(evidence[field] is False, "non-execution evidence authority")
    # Retain the actual selected process bytes and independently reconstruct
    # the non-execution report; capture success is not process success.
    args.plan = directory / (action + "-plan.stdout")
    args.receipt = directory / (action + "-receipt.stdout")
    args.plan.write_bytes(plan_bytes)
    args.receipt.write_bytes(receipt)
    args.output = directory / (action + "-bundle")
    retained = setup_bundle.capture(args)
    args.bundle = args.output
    args.manifest_sha256 = retained["manifest_sha256"]
    require(setup_bundle.verify(args) == retained, "real setup bundle verification")
    require(all(retained[key] == value for key, value in evidence.items()),
            "retained setup review mismatch")
    require((args.bundle / setup_bundle.PLAN).read_bytes() == plan_bytes and
            (args.bundle / setup_bundle.RECEIPT).read_bytes() == receipt,
            "real setup bytes rewritten")
    return evidence


def assert_no_connection(sentinel):
    try:
        conn, _ = sentinel.accept()
    except BlockingIOError:
        return
    conn.close()
    raise Refusal("unexpected loopback sentinel connection")


def scenario(binary, directory, config, plan_bytes, plan, source, policy, port, sentinel):
    directory.mkdir(mode=0o700)
    plan_digest = sha(plan_bytes)
    selected = flags(config, plan, plan_digest, source, policy, port)
    preparation, err, _ = run(binary, directory, ["prepare-execute", *selected], 0)
    require(not err, "offline preparation stderr")
    prepared = reviewer.decode_artifact(preparation)
    require(set(prepared) == {
        "preparation_version", "identity", "offline_preparation_only",
        "strategy_execution_enabled", "authenticated_demo_qualification_claimed",
        "ownership_release_authorized", "automatic_restart_allowed",
    }, "offline preparation fields")
    require(prepared["preparation_version"] == reviewer.VERSION and
            prepared["offline_preparation_only"] is True, "offline preparation version")
    for field in ("strategy_execution_enabled", "authenticated_demo_qualification_claimed",
                  "ownership_release_authorized", "automatic_restart_allowed"):
        require(prepared[field] is False, "offline preparation authority")
    review_setup(directory, "prepare-execute", plan, plan_bytes, preparation, 0,
                 source, policy, port)
    assert_no_connection(sentinel)
    # Prepare with a poisoned but unused environment. Execution reaches only
    # the malformed port parser, not a live database or authenticated venue.
    env = {
        "APEXES_FUTURES_DEMO_DATABASE_URL":
            f"postgresql://fixture:{PASSWORD}@127.0.0.1:99999/invalid",
        "APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL":
            f"postgresql://fixture:{PASSWORD}@127.0.0.1:{sentinel.getsockname()[1]}/invalid",
        "APEXES_FUTURES_DEMO_API_KEY": KEY,
        "APEXES_FUTURES_DEMO_API_SECRET": SECRET,
        "APEXES_FUTURES_DEMO_RELAY_TOKEN": TOKEN,
    }
    repeated, err, _ = run(binary, directory, ["prepare-execute", *selected], 0, env)
    require(preparation == repeated and not err, "preparation depends on environment")
    refused, err, observed = run(binary, directory, ["check-runtime", *selected], 1, env)
    require(not refused and err, "runtime refusal must not emit positive receipt")
    review_setup(directory, "check-runtime", plan, plan_bytes, refused, observed, source, policy, port)
    # Both state-changing setup commands receive deliberately invalid DB URLs.
    # This must refuse before any authenticated startup or provisioning.
    setup_env = {**env, "APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL":
                 env["APEXES_FUTURES_DEMO_DATABASE_URL"]}
    common = selected[:9]
    require(common[-2] == "--confirm-plan-sha256", "setup common flags")
    for action in ("provision", "observe"):
        action_flags = list(common)
        if action == "provision":
            action_flags += ["--confirm-migration-db-sha256", plan["migration_database_sha256"]]
        refused, err, observed = run(binary, directory, [action, *action_flags], 1, setup_env)
        require(not refused and err, "setup refusal must not emit positive receipt")
        review_setup(directory, action, plan, plan_bytes, refused, observed)
    report_bytes, err, observed = run(binary, directory, ["execute", *selected], 1, env)
    require(b"ownership_claim_refused" in err, "missing typed startup diagnostic")
    report = reviewer.decode_artifact(report_bytes)
    require(report["identity"] == prepared["identity"], "preparation/report identity differs")
    require(report["identity"]["plan_sha256"] == plan_digest, "real exact plan digest differs")
    require(report["ownership_claimed"] is None, "unknown ownership reported as known")
    require(report["strategy_execution_enabled"] is False, "unexpected execution")
    assert_no_connection(sentinel)
    manifest_digest = bundle_selection(directory, plan_bytes, report_bytes,
                                       observed, source, policy, port)
    return manifest_digest


def qualify(binary):
    require(binary.is_file() and os.access(binary, os.X_OK), "compiled operator required")
    with tempfile.TemporaryDirectory(prefix="apexes-demo-binary-") as path:
        root = Path(path)
        config, raw = fixture(root)
        with socket.socket() as sentinel:
            sentinel.bind(("127.0.0.1", 0))
            sentinel.listen()
            sentinel.setblocking(False)
            plan_bytes, err, _ = run(binary, root, ["plan", str(config)], 0)
            require(not err, "offline plan stderr")
            plan = reviewer.decode_artifact(plan_bytes)
            reviewer.validate_plan(plan)
            require(plan["source_sha256"] == sha(SOURCE), "real source digest mismatch")
            require(plan["parameters"] == {"period": "2", "size": "0.01"},
                    "real canonical parameters mismatch")
            plan_digest = sha(plan_bytes)
            direct = scenario(binary, root / "direct", config, plan_bytes, plan,
                              "direct", "observe-only", None, sentinel)
            relay = scenario(binary, root / "relay", config, plan_bytes, plan,
                             "loopback-relay", "cancel-owned-order",
                             sentinel.getsockname()[1], sentinel)
            require(direct != relay, "execution contracts were conflated")
            stale = flags(config, plan, plan_digest, "direct", "observe-only", None)
            raw["migration_database_sha256"] = "e" * 64
            config.write_text(json.dumps(raw), encoding="utf-8")
            changed_bytes, _, _ = run(binary, root, ["plan", str(config)], 0)
            changed = reviewer.decode_artifact(changed_bytes)
            require(changed["owner_sha256"] == plan["owner_sha256"] and
                    changed["runtime_database_sha256"] == plan["runtime_database_sha256"],
                    "migration-only mutation affected owner/runtime fixture")
            require(sha(changed_bytes) != plan_digest, "migration-only plan mutation ignored")
            for action in ("prepare-execute", "execute"):
                out, err, _ = run(binary, root, [action, *stale], 1)
                require(not out and b"execution confirmation differs" in err,
                        "stale exact plan was admitted")
            assert_no_connection(sentinel)
    return {
        "kind": "synthetic_offline_real_binary_evidence",
        "real_binary_plan_and_report_reviewed": True,
        "direct_and_relay_contracts_reviewed": True,
        "non_execution_preparation_and_refusals_reviewed": True,
        "non_execution_evidence_bundles_verified": True,
        "migration_only_plan_change_refused": True,
        "authenticated_demo_qualification_claimed": False,
        "ownership_release_authorized": False,
        "automatic_restart_allowed": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = qualify(args.binary.resolve(strict=True))
    except (Refusal, reviewer.Refusal, OSError, subprocess.SubprocessError, ValueError):
        print("Synthetic real-binary evidence qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
