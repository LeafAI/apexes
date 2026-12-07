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


def invoke_selected(install, pin, directory, args, expected):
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
    process = subprocess.run(
        ["/bin/bash", str(launcher), "--product", "binance-usdm-demo",
         "--native-install", str(install), "--binary-sha256", pin, *args],
        cwd=directory, env=environment, stdin=subprocess.DEVNULL,
        capture_output=True, timeout=25, check=False,
    )
    q.require(process.returncode == expected, "explicit product launcher exit status")
    q.require(len(process.stdout) <= q.MAX_OUTPUT and
              len(process.stderr) <= q.MAX_OUTPUT, "explicit product launcher output bounds")
    return process.stdout, process.stderr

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
        plan = review.decode_artifact(staged)
        review.validate_plan(plan)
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
            "native_recovery_requires_selected_runtime": True,
            "native_audit_requires_selected_marker_and_runtime": True,
            "native_income_audit_requires_marker_and_runtime": True,
            "native_history_audit_requires_marker_and_runtime": True,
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
