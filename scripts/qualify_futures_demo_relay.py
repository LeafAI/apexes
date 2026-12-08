#!/usr/bin/env python3
"""Qualify the actual native relay package without contacting its upstream."""
import argparse
import json
import os
from pathlib import Path
import platform
import re
import socket
import subprocess
import sys
import tempfile

import package_futures_demo_macos as artifact
import run_futures_demo_native as native
import stage_futures_demo_native as stage

ROOT = Path(__file__).resolve().parent
PROFILE = native.RELAY_PROFILE
TOKEN = "SyntheticRelayQualificationNeverReal0123456789"


def require(condition, message):
    if not condition:
        raise stage.Refusal(message)


def qualify_install(install, binary_pin, manifest_pin, root):
    commands = (
        [sys.executable, "-I", "-B", str(ROOT / "run_futures_demo_relay.py"),
         "--install", str(install)],
        [sys.executable, "-I", "-B", str(install / "run_futures_demo_relay.py")],
    )
    env = {"HOME": str(root), "PATH": os.defpath, "LC_ALL": "C",
           native.KEY: "not-a-venue-key", native.SECRET: "not-a-venue-secret",
           native.RUNTIME: "not-a-database-url", native.MIGRATION: "not-a-migration-url"}
    pins = ["--binary-sha256", binary_pin, "--manifest-sha256", manifest_pin]

    def invoke(command, action, extra, selected_env):
        proc = subprocess.run([*command, action, *pins, *extra], cwd=root,
                              env=selected_env, stdin=subprocess.DEVNULL,
                              capture_output=True, timeout=20, check=False)
        require(len(proc.stdout) <= 65536 and len(proc.stderr) <= 65536,
                "relay diagnostic size")
        require(TOKEN.encode() not in proc.stdout + proc.stderr
                and b"not-a-venue-secret" not in proc.stdout + proc.stderr,
                "relay diagnostic disclosure")
        return proc

    # The real CLI binds loopback before upstream subscription. Occupy that
    # port throughout each invocation, so even a valid credential selection
    # cannot lead to an actual exchange connection.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as occupied:
        occupied.bind(("127.0.0.1", 0))
        occupied.listen()
        port = occupied.getsockname()[1]
        flags = ["--port", str(port), "--instruments", "ETHUSDT,BTCUSDT"]
        for command in commands:
            proc = invoke(command, "verify", [], {})
            require(proc.returncode == 0 and not proc.stderr, "relay verification failed")
            receipt = json.loads(proc.stdout)
            require(receipt["package_version"] == PROFILE.version
                    and receipt["manifest_sha256"] == manifest_pin
                    and receipt["binary_sha256"] == binary_pin
                    and receipt["independent_manifest_pin_matched"] is True
                    and receipt["native_execution_authorized"] is False,
                    "relay verification identity")
            for invalid in (env, {**env, native.RELAY_TOKEN: "invalid"}):
                proc = invoke(command, "launch", flags, invalid)
                require(proc.returncode == 1 and not proc.stdout and
                        b"relay selection refused" in proc.stderr, "missing/invalid relay token")
            proc = invoke(command, "launch", flags, {**env, native.RELAY_TOKEN: TOKEN})
            require(proc.returncode == 1 and not proc.stdout
                    and b"cannot bind demo relay loopback port" in proc.stderr,
                    "real relay must reach occupied loopback bind, not upstream")
    return {"native_relay_installation_verified": True,
            "native_relay_token_admission_verified": True,
            "native_relay_occupied_loopback_bind_verified": True,
            "upstream_connection_attempted": False,
            "authenticated_demo_qualification_claimed": False}


def qualify(binary, architecture=None, output=None, commit=None, run_id=None, attempt=None):
    with binary.open("rb") as stream:
        pin = artifact.checksum(stream, binary.stat().st_size)
    with tempfile.TemporaryDirectory(prefix="apexes-native-relay-") as temp:
        root = Path(temp)
        install = root / "relay"
        if architecture is None:
            require(output is None and commit is None and run_id is None and attempt is None,
                    "artifact identity is macOS-specific")
            receipt = stage.stage(binary, pin, install, ROOT, profile=PROFILE)
            return qualify_install(install, pin, receipt["manifest_sha256"], root)
        require(platform.system() == "Darwin" and platform.machine() == architecture,
                "actual native macOS architecture required")
        require(output is not None and type(commit) is str
                and re.fullmatch("[0-9a-f]{40}", commit) is not None
                and type(run_id) is str and run_id.isascii() and run_id.isdecimal()
                and type(attempt) is str and attempt.isascii() and attempt.isdecimal(),
                "explicit CI artifact identity required")
        os.mkdir(output, 0o700)
        archive = output / "apexes-futures-demo-gateway.tar"
        receipt = artifact.pack(binary, pin, architecture, archive, profile=PROFILE)
        require(artifact.install(archive, receipt["archive_sha256"], pin, architecture,
                                 install, profile=PROFILE) == receipt,
                "relay archive reinstall identity")
        verified = qualify_install(install, pin, receipt["manifest_sha256"], root)
        result = {**receipt, **verified, "commit": commit, "run_id": run_id, "run_attempt": attempt}
        stage.write_manifest(output / "receipt.json", result)
        return result


def main():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--architecture", choices=sorted(artifact.CPUS))
    p.add_argument("--output", type=Path)
    p.add_argument("--commit")
    p.add_argument("--run-id")
    p.add_argument("--attempt")
    args = p.parse_args()
    try:
        result = qualify(args.binary, args.architecture, args.output, args.commit,
                         args.run_id, args.attempt)
    except (stage.Refusal, OSError, ValueError, subprocess.SubprocessError):
        print("Native relay qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
