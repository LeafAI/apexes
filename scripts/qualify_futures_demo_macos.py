#!/usr/bin/env python3
"""Build artifact receipts from the selected actual native executable on macOS."""
import argparse
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import tempfile

import package_futures_demo_macos as artifact
import qualify_futures_demo_binary_evidence as q
import qualify_futures_demo_native as native
import review_futures_demo_operator as review
import stage_futures_demo_native as stage


def run(binary, architecture, output, commit, run_id, attempt):
    q.require(platform.system() == "Darwin" and platform.machine() == architecture,
              "native macOS architecture required")
    q.require(re.fullmatch("[0-9a-f]{40}", commit) is not None and
              run_id.isdecimal() and attempt.isdecimal(), "explicit CI identity required")
    verified = native.qualify(binary)
    with binary.open("rb") as stream:
        pin = artifact.checksum(stream, binary.stat().st_size)
    os.mkdir(output, 0o700)
    archive = output / "futures-demo-operator.tar"
    receipt = artifact.pack(binary, pin, architecture, archive)
    with tempfile.TemporaryDirectory(prefix="futures-demo-macos-reinstall-") as temp:
        root = Path(temp)
        install = root / "install"
        q.require(artifact.install(archive, receipt["archive_sha256"], pin,
                                   architecture, install) == receipt,
                  "native artifact installation receipt drift")
        config, _ = q.fixture(root)
        original, err, _ = q.run(binary, root, ["plan", str(config)], 0)
        q.require(not err, "original plan stderr")
        installed, err = native.invoke(install, pin, root, ["plan", str(config)], 0)
        q.require(installed == original and not err, "reinstalled plan output drift")
        integrity_ok = native.qualify_install_integrity(install, pin, receipt["manifest_sha256"],
                                                        root, config, original)
        plan = review.decode_artifact(installed)
        review.validate_plan(plan)
        relay_ok = native.qualify_relay_admission(install, pin, receipt["manifest_sha256"],
                                                  root, config, plan, installed)
        selected = q.flags(config, plan, q.sha(installed), "direct", "observe-only", None)
        original, err, _ = q.run(binary, root, ["prepare-execute", *selected], 0)
        q.require(not err, "original preparation stderr")
        prepared, err = native.invoke(install, pin, root, ["prepare-execute", *selected], 0)
        q.require(prepared == original and not err, "reinstalled preparation output drift")
        workspace_ok = native.qualify_workspace(install, pin, root, config, installed, prepared)
        out, err = native.invoke(install, pin, root, ["execute", str(config)], 2)
        q.require(not out and err, "reinstalled execution confirmation must refuse")
        out, err = native.invoke(install, pin, root, ["inspect-recovery", *selected[:9]], 1)
        q.require(not out and b"missing APEXES_FUTURES_DEMO_DATABASE_URL" in err,
                  "reinstalled recovery must require selected runtime")
        out, err = native.invoke(install, pin, root, ["audit-recovery", *selected[:9]], 2)
        q.require(not out and err, "reinstalled audit must require original marker")
        out, err = native.invoke(install, pin, root, ["audit-recovery", *selected[:9],
            "--confirm-epoch", "1", "--confirm-session-id", "1c5e0000-0000-4000-8000-000000000001"], 1)
        q.require(not out and b"missing APEXES_FUTURES_DEMO_DATABASE_URL" in err,
                  "reinstalled audit must require selected runtime")

        out, err = native.invoke(install, pin, root, ["audit-recovery-income", *selected[:9]], 2)
        q.require(not out and err, "income audit must require original marker")
        out, err = native.invoke(install, pin, root, ["audit-recovery-income", *selected[:9],
            "--confirm-epoch", "1", "--confirm-session-id", "1c5e0000-0000-4000-8000-000000000001"], 1)
        q.require(not out and b"missing APEXES_FUTURES_DEMO_DATABASE_URL" in err,
                  "income audit must require dedicated runtime")

        out, err = native.invoke(install, pin, root, ["audit-recovery-history", *selected[:9]], 2)
        q.require(not out and err, "history audit must require original marker")
        out, err = native.invoke(install, pin, root, ["audit-recovery-history", *selected[:9],
            "--confirm-epoch", "1", "--confirm-session-id", "1c5e0000-0000-4000-8000-000000000001"], 1)
        q.require(not out and b"missing APEXES_FUTURES_DEMO_DATABASE_URL" in err,
                  "history audit must require dedicated runtime")

        terminal_ok = native.qualify_terminal_admission(install, pin, root, selected)

    result = {**receipt, **verified, "commit": commit, "run_id": run_id,
              "run_attempt": attempt, "macos_version": platform.mac_ver()[0],
              "build_profile": "dev-without-debug-info",
              "reinstalled_plan_and_preparation_match": True,
              "reinstalled_independent_manifest_and_support_integrity_verified": integrity_ok,
              "reinstalled_explicit_relay_token_admission_verified": relay_ok,
              "reinstalled_rehearsal_workspace_verified": workspace_ok,
              "reinstalled_execution_requires_confirmation": True,
              "reinstalled_recovery_requires_selected_runtime": True,
              "reinstalled_audit_requires_selected_marker_and_runtime": True,
              "reinstalled_income_audit_requires_marker_and_runtime": True,
              "reinstalled_history_audit_requires_marker_and_runtime": True,
              "reinstalled_terminal_reconciliation_requires_independent_confirmation": terminal_ok,
              "signed_release_claimed": False}
    stage.write_manifest(output / "receipt.json", result)
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--architecture", choices=sorted(artifact.CPUS), required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--commit", required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--attempt", required=True)
    args = p.parse_args()
    try:
        result = run(args.binary.resolve(strict=True), args.architecture, args.output,
                     args.commit, args.run_id, args.attempt)
    except (q.Refusal, review.Refusal, stage.Refusal, OSError, ValueError,
            subprocess.SubprocessError):
        print("Native macOS CI qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
