#!/usr/bin/env python3
"""Qualify the actual staged executable offline; no demo credentials needed."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import qualify_futures_demo_binary_evidence as q
import review_futures_demo_operator as review
import prepare_futures_demo_workspace as workspace
import stage_futures_demo_native as stage


def invoke(install, pin, directory, args, expected):
    process = subprocess.run(
        [sys.executable, "-B", str(install / stage.LAUNCHER),
         "--binary-sha256", pin, *args],
        cwd=directory, env={"HOME": str(directory), "PATH": "/nonexistent",
                            "RUST_BACKTRACE": "0"},
        stdin=subprocess.DEVNULL, capture_output=True, timeout=25, check=False,
    )
    q.require(process.returncode == expected, "native launcher exit status")
    q.require(len(process.stdout) <= q.MAX_OUTPUT and
              len(process.stderr) <= q.MAX_OUTPUT, "native launcher output bounds")
    return process.stdout, process.stderr


def invoke_selected(install, pin, directory, args, expected, manifest_pin=None):
    """Exercise the same explicit product route an operator uses."""
    launcher = Path(__file__).resolve().parent / "run-testnet.sh"
    environment = {
        "HOME": str(directory),
        "PATH": os.path.dirname(sys.executable) + os.pathsep + os.defpath,
        "RUST_BACKTRACE": "0",
        # Inherited Spot and demo credentials are intentionally invalid
        # fixtures. Offline preparation must never use them or enter Spot.
        "APEXES_NETWORK": "mainnet",
        "APEXES_BINANCE_CONFIG": str(directory / "nonexistent-spot.yaml"),
        "APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY": "invalid-fixture",
        "APEXES_FUTURES_DEMO_API_KEY": "invalid-fixture",
        "APEXES_FUTURES_DEMO_DATABASE_URL": "invalid-fixture",
    }
    pins = [] if manifest_pin is None else ["--manifest-sha256", manifest_pin]
    process = subprocess.run(
        ["/bin/bash", str(launcher), "--product", "binance-usdm-demo",
         "--native-install", str(install), "--binary-sha256", pin, *pins, *args],
        cwd=directory, env=environment, stdin=subprocess.DEVNULL,
        capture_output=True, timeout=25, check=False,
    )
    q.require(process.returncode == expected, "explicit product launcher exit status")
    q.require(len(process.stdout) <= q.MAX_OUTPUT and
              len(process.stderr) <= q.MAX_OUTPUT, "explicit product launcher output bounds")
    return process.stdout, process.stderr

def qualify_relay_admission(install, pin, manifest_pin, root, config, plan, plan_raw):
    # The compiled CLI must receive a valid, explicit relay token before
    # requiring a runtime connection. No database URL or venue credentials
    # are present; these are admission-only checks, never exchange execution.
    scripts = Path(__file__).resolve().parent
    base = ["--binary-sha256", pin]
    direct = [sys.executable, "-I", "-B", str(install / stage.LAUNCHER), *base]
    trusted = [sys.executable, "-I", "-B", str(scripts / stage.LAUNCHER),
               "--launch-install", str(install), *base, "--manifest-sha256", manifest_pin]
    product = ["/bin/bash", str(scripts / "run-testnet.sh"), "--product", "binance-usdm-demo",
               "--native-install", str(install), *base]
    commands = (direct, trusted, product, [*product, "--manifest-sha256", manifest_pin])
    relay = q.flags(config, plan, q.sha(plan_raw), "loopback-relay", "observe-only", 1234)
    direct_flags = q.flags(config, plan, q.sha(plan_raw), "direct", "observe-only", None)
    token_key = "APEXES_FUTURES_DEMO_RELAY_TOKEN"
    env = {"HOME": str(root), "PATH": os.path.dirname(sys.executable) + os.pathsep + os.defpath,
           "LC_ALL": "C", "RUST_BACKTRACE": "0"}

    def invoke_admission(command, flags, token, expected):
        selected = dict(env)
        if token is not None:
            selected[token_key] = token
        process = subprocess.run([*command, "execute", *flags], cwd=root, env=selected,
                                 stdin=subprocess.DEVNULL, capture_output=True,
                                 timeout=25, check=False)
        q.require(process.returncode == 1 and not process.stdout and expected in process.stderr,
                  "selected relay credential admission drift")
        q.require(len(process.stderr) <= q.MAX_OUTPUT and q.TOKEN.encode() not in process.stderr,
                  "relay admission diagnostic bounds or disclosure")

    for command in commands:
        invoke_admission(command, relay, None, b"missing APEXES_FUTURES_DEMO_RELAY_TOKEN")
        invoke_admission(command, relay, "invalid", b"invalid loopback relay configuration")
        invoke_admission(command, relay, q.TOKEN, b"missing APEXES_FUTURES_DEMO_DATABASE_URL")
        invoke_admission(command, direct_flags, "invalid", b"missing APEXES_FUTURES_DEMO_DATABASE_URL")
    return True


def qualify_install_integrity(install, pin, manifest_pin, root, config, original):
    """Exercise trusted offline verification and actual pinned product launch."""
    launcher = Path(__file__).resolve().parent / stage.LAUNCHER
    command = [sys.executable, "-I", "-B", str(launcher), "--verify-install",
               str(install), "--binary-sha256", pin, "--manifest-sha256", manifest_pin]
    env = {"HOME": str(root), "PATH": "/nonexistent", "RUST_BACKTRACE": "0"}

    def verify(expected):
        proc = subprocess.run(command, cwd=root, env=env, stdin=subprocess.DEVNULL,
                              capture_output=True, timeout=30, check=False)
        q.require(proc.returncode == expected, "trusted verification exit status")
        q.require(len(proc.stdout) <= q.MAX_OUTPUT and len(proc.stderr) <= q.MAX_OUTPUT,
                  "trusted verification output bounds")
        if expected:
            q.require(not proc.stdout and proc.stderr, "verification refusal output")
            return None
        q.require(not proc.stderr, "trusted verification stderr")
        return review.decode_artifact(proc.stdout)

    verified = verify(0)
    q.require(verified["independent_manifest_pin_matched"] is True
              and verified["local_installation_consistent"] is True
              and verified["native_execution_authorized"] is False
              and verified["support_code_provenance_attested"] is False
              and verified["authenticated_demo_qualification_claimed"] is False
              and verified["manifest_sha256"] == manifest_pin
              and verified["binary_sha256"] == pin,
              "trusted installation verification claims")
    routed, err = invoke_selected(install, pin, root, ["plan", str(config)], 0, manifest_pin)
    q.require(routed == original and not err, "manifest-pinned product plan drift")
    wrong = "0" * 64 if manifest_pin != "0" * 64 else "1" * 64
    out, err = invoke_selected(install, pin, root, ["plan", str(config)], 1, wrong)
    q.require(not out and err, "wrong manifest pin must refuse")
    # Modify a fixture-owned support file and restore its exact bytes.
    # Neither native route may execute the actual binary while it is changed.
    member = install / "grant_futures_demo_runtime.sql"
    raw = member.read_bytes()
    try:
        member.chmod(0o600)
        member.write_bytes(raw + b"\n-- qualification mutation\n")
        member.chmod(0o400)
        verify(1)
        for selected_pin in (None, manifest_pin):
            out, err = invoke_selected(install, pin, root, ["plan", str(config)], 1, selected_pin)
            q.require(not out and err, "modified support file must refuse")
    finally:
        member.chmod(0o600)
        member.write_bytes(raw)
        member.chmod(0o400)
    q.require(verify(0) == verified, "restored exact installation receipt drift")
    return True


def qualify_workspace(install, pin, root, config, plan_bytes, prepare_bytes):
    # The fixture has an invented credential and database identities. Invoke
    # the actual packaged tool through Python, without inherited environment.
    values = json.loads(config.read_text())
    source = config.parent / values.pop("strategy_path")
    source_pin = values.pop("source_sha256")
    selection = root / "explicit rehearsal selection.json"
    selection.write_bytes(workspace.encoded({"plan": values, "execution": {
        "duration_seconds": 10, "drain_seconds": 5, "max_orders": 1,
        "max_market_events": 10, "market_source": "direct",
        "drain_policy": "observe-only", "relay_port": None}}))
    selection_pin = q.sha(selection.read_bytes())
    output = root / "rehearsal"
    command = [sys.executable, "-B", str(install / "prepare_futures_demo_workspace.py")]
    pins = ["--selection-sha256", selection_pin, "--source-sha256", source_pin,
            "--binary-sha256", pin]
    def invoke_workspace(arguments):
        process = subprocess.run(command + arguments, cwd=root, stdin=subprocess.DEVNULL,
                                 env={"HOME": str(root), "PATH": "/nonexistent"},
                                 capture_output=True, timeout=90, check=False)
        q.require(process.returncode == 0 and not process.stderr,
                  "installed workspace command refused")
        return review.decode_artifact(process.stdout)
    result = invoke_workspace(["prepare", "--selection", str(selection),
                               "--source", str(source), "--install", str(install),
                               "--output", str(output), *pins])
    q.require((output / workspace.PLAN).read_bytes() == plan_bytes and
              (output / workspace.PREPARE).read_bytes() == prepare_bytes,
              "workspace real offline output drift")
    checked = invoke_workspace(["verify", "--workspace", str(output),
                                "--manifest-sha256", result["manifest_sha256"], *pins])
    q.require(checked == result and result["independent_operator_review_required"] and
              all(result[key] is False for key in workspace.AUTHORITY),
              "workspace verification or authority drift")
    return True


def qualify_terminal_admission(install, pin, root, selected, *, product_route=False):
    """Check the actual packaged mutation boundary with no real credentials."""
    base = ["reconcile-terminal", *selected[:9]]
    flags = [
        "--confirm-epoch", "1",
        "--confirm-session-id", "1c5e0000-0000-4000-8000-000000000001",
        "--confirm-pending-order", "1c5e0000-0000-4000-8000-000000000002",
        "--confirm-inspection-sha256", "a" * 64,
        "--confirm-history-selection-sha256", "b" * 64,
        "--confirm-history-not-before-ms", "8000",
        "--confirm-journal-write", "reconcile-terminal-only",
    ]
    for i in range(0, len(flags), 2):
        incomplete = base + flags[:i] + flags[i + 2:]
        out, err = invoke(install, pin, root, incomplete, 2)
        q.require(not out and err, "native reconciliation missing confirmation must refuse")
        if product_route:
            out, err = invoke_selected(install, pin, root, incomplete, 2)
            q.require(not out and err, "product reconciliation missing confirmation must refuse")
    for flag, bad in (
        ("--confirm-epoch", "0"),
        ("--confirm-pending-order", "00000000-0000-0000-0000-000000000000"),
        ("--confirm-inspection-sha256", "bad"),
        ("--confirm-history-selection-sha256", "bad"),
        ("--confirm-history-not-before-ms", "0"),
        ("--confirm-journal-write", "resume"),
    ):
        changed = base + flags
        changed[changed.index(flag) + 1] = bad
        out, err = invoke(install, pin, root, changed, 1)
        q.require(not out and b"explicit original marker" in err,
                  "native reconciliation invalid confirmation must refuse before runtime")
        if product_route:
            out, err = invoke_selected(install, pin, root, changed, 1)
            q.require(not out and b"explicit original marker" in err,
                      "product reconciliation invalid confirmation must refuse before runtime")
    wrong_plan = base + flags
    wrong_plan[wrong_plan.index("--confirm-plan-sha256") + 1] = "f" * 64
    out, err = invoke(install, pin, root, wrong_plan, 1)
    q.require(not out and b"execution confirmation differs" in err,
              "native reconciliation wrong plan must refuse")
    if product_route:
        out, err = invoke_selected(install, pin, root, wrong_plan, 1)
        q.require(not out and b"execution confirmation differs" in err,
                  "product reconciliation wrong plan must refuse")
    out, err = invoke(install, pin, root, base + flags, 1)
    q.require(not out and b"missing APEXES_FUTURES_DEMO_DATABASE_URL" in err,
              "native reconciliation must require dedicated runtime URL")
    return True


def qualify(binary):
    with tempfile.TemporaryDirectory(prefix="apexes-native-real-") as tmp:
        root = Path(tmp)
        config, _ = q.fixture(root)
        before, err, _ = q.run(binary, root, ["plan", str(config)], 0)
        q.require(not err, "original plan stderr")
        digest = hashlib.sha256()
        with binary.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        checksum = digest.hexdigest()
        install = root / "native install"
        receipt = stage.stage(binary, checksum, install, Path(__file__).resolve().parent)
        q.require(receipt["native_binary_sha256"] == checksum, "staged binary identity")
        staged, err = invoke(install, checksum, root, ["plan", str(config)], 0)
        q.require(staged == before and not err, "staged plan output drift")
        routed, err = invoke_selected(install, checksum, root, ["plan", str(config)], 0)
        q.require(routed == before and not err, "selected product plan output drift")
        integrity_ok = qualify_install_integrity(install, checksum, receipt["manifest_sha256"],
                                                 root, config, before)
        plan = review.decode_artifact(staged)
        review.validate_plan(plan)
        relay_ok = qualify_relay_admission(install, checksum, receipt["manifest_sha256"],
                                            root, config, plan, staged)
        selected = q.flags(config, plan, q.sha(staged), "direct", "observe-only", None)
        original, err, _ = q.run(binary, root, ["prepare-execute", *selected], 0)
        q.require(not err, "original preparation stderr")
        prepared, err = invoke(install, checksum, root, ["prepare-execute", *selected], 0)
        q.require(prepared == original and not err, "staged preparation output drift")
        routed, err = invoke_selected(install, checksum, root, ["prepare-execute", *selected], 0)
        q.require(routed == original and not err, "selected product preparation output drift")
        out, err = invoke_selected(install, checksum, root, ["execute", str(config)], 2)
        q.require(not out and err, "selected product unconfirmed execution must refuse")
        out, err = invoke_selected(install, checksum, root, ["inspect-recovery", str(config)], 2)
        q.require(not out and err, "selected product unconfirmed recovery must refuse")
        workspace_ok = qualify_workspace(install, checksum, root, config, staged, prepared)
        out, err = invoke(install, checksum, root, ["execute", str(config)], 2)
        q.require(not out and err, "unconfirmed execution must refuse")
        out, err = invoke(install, checksum, root, ["inspect-recovery", str(config)], 2)
        q.require(not out and err, "unconfirmed recovery inspection must refuse")
        out, err = invoke(install, checksum, root, ["inspect-recovery", *selected[:9]], 1)
        q.require(not out and b"missing APEXES_FUTURES_DEMO_DATABASE_URL" in err,
                  "staged inspection must require dedicated runtime URL")
        out, err = invoke(install, checksum, root, ["audit-recovery", *selected[:9]], 2)
        q.require(not out and err, "audit without marker must refuse")
        out, err = invoke(install, checksum, root, ["audit-recovery", *selected[:9],
            "--confirm-epoch", "1", "--confirm-session-id", "1c5e0000-0000-4000-8000-000000000001"], 1)
        q.require(not out and b"missing APEXES_FUTURES_DEMO_DATABASE_URL" in err,
                  "staged audit must require dedicated runtime URL")
        out, err = invoke(install, checksum, root, ["audit-recovery-income", *selected[:9]], 2)
        q.require(not out and err, "income audit must require original marker")
        out, err = invoke(install, checksum, root, ["audit-recovery-income", *selected[:9],
            "--confirm-epoch", "1", "--confirm-session-id", "1c5e0000-0000-4000-8000-000000000001"], 1)
        q.require(not out and b"missing APEXES_FUTURES_DEMO_DATABASE_URL" in err,
                  "income audit must require dedicated runtime")
        out, err = invoke(install, checksum, root, ["audit-recovery-history", *selected[:9]], 2)
        q.require(not out and err, "history audit must require original marker")
        out, err = invoke(install, checksum, root, ["audit-recovery-history", *selected[:9],
            "--confirm-epoch", "1", "--confirm-session-id", "1c5e0000-0000-4000-8000-000000000001"], 1)
        q.require(not out and b"missing APEXES_FUTURES_DEMO_DATABASE_URL" in err,
                  "history audit must require dedicated runtime")
        terminal_ok = qualify_terminal_admission(install, checksum, root, selected, product_route=True)
        incorrect = "0" * 64 if checksum != "0" * 64 else "1" * 64
        out, err = invoke_selected(install, incorrect, root, ["plan", str(config)], 1)
        q.require(not out and err, "selected product wrong native binary pin must refuse")
        out, err = invoke(install, incorrect, root, ["plan", str(config)], 1)
        q.require(not out and err, "wrong native binary pin must refuse")
        return {
            "native_plan_and_preparation_match": True,
            "native_rehearsal_workspace_verified": workspace_ok,
            "native_execution_requires_confirmation": True,
            "native_binary_pin_enforced": True,
            "native_independent_manifest_and_support_integrity_verified": integrity_ok,
            "native_explicit_relay_token_admission_verified": relay_ok,
            "native_recovery_requires_selected_runtime": True,
            "native_audit_requires_selected_marker_and_runtime": True,
            "native_income_audit_requires_marker_and_runtime": True,
            "native_history_audit_requires_marker_and_runtime": True,
            "native_terminal_reconciliation_requires_independent_confirmation": terminal_ok,
            "authenticated_demo_qualification_claimed": False,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = qualify(args.binary.resolve(strict=True))
    except (q.Refusal, review.Refusal, stage.Refusal, OSError, ValueError,
            subprocess.SubprocessError):
        print("Offline native operator qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
