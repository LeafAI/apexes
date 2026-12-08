#!/usr/bin/env python3
"""Stage a native Futures demo operator for a trusted local deployment.

Supply a previously built, independently selected native binary and exact
SHA-256. No build, download, credential lookup, network or trading occurs.
The output is a new private directory; never overwrites an existing install.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import stat
import sys

import run_futures_demo_native as native

VERSION = "apexes-futures-demo-native-v4"
BIN = "futures-demo-operator"
LAUNCHER = "run_futures_demo_native.py"
SUPPORT = (
    "review_futures_demo_operator.py",
    "bundle_futures_demo_evidence.py",
    "review_futures_demo_setup.py",
    "bundle_futures_demo_setup.py",
    "review_futures_demo_recovery.py",
    "bundle_futures_demo_recovery.py",
    "rehearse_futures_demo_recovery.py",
    "review_futures_demo_flat_readiness.py",
    "review_futures_demo_paired_audit.py",
    "review_futures_demo_archived_audit.py",
    "review_futures_demo_finalization.py",
    "review_futures_demo_terminal.py",
    "bundle_futures_demo_terminal.py",
    "prepare_futures_demo_workspace.py",
    "apply_futures_demo_native_grants.py",
    "grant_futures_demo_runtime.sql",
    "prepare_futures_demo_native_schema.py",
    "prepare_futures_demo_schema.sql",
    "qualify_futures_demo_native_setup.py",
)
MAX_BINARY_BYTES = 512 * 1024 * 1024
MAX_SCRIPT_BYTES = 256 * 1024
HEX = frozenset("0123456789abcdef")


class Refusal(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise Refusal(message)


def digest(value):
    require(isinstance(value, str) and len(value) == 64 and
            all(c in HEX for c in value), "canonical binary SHA-256 required")
    return value


def opened(path, limit, executable=False):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode), "regular input file required")
        require(0 < info.st_size <= limit, "input size outside bounds")
        if executable:
            require(bool(info.st_mode & 0o111), "native input executable required")
        return fd, info
    except BaseException:
        os.close(fd)
        raise


def copy_pinned(path, destination, limit, expected=None, executable=False):
    fd, before = opened(path, limit, executable)
    checksum = hashlib.sha256()
    count = 0
    try:
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
        with os.fdopen(os.open(destination, flags, 0o600), "wb") as out:
            while True:
                chunk = os.read(fd, min(1024 * 1024, limit + 1 - count))
                if not chunk:
                    break
                count += len(chunk)
                require(count <= limit, "input size outside bounds")
                checksum.update(chunk)
                out.write(chunk)
            after = os.fstat(fd)
            require((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns,
                     before.st_ctime_ns) ==
                    (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns,
                     after.st_ctime_ns) and count == before.st_size,
                    "input changed while staging")
            actual = checksum.hexdigest()
            require(expected is None or actual == expected, "binary SHA-256 mismatch")
            out.flush()
            os.fchmod(out.fileno(), 0o500 if executable else 0o400)
            os.fsync(out.fileno())
    finally:
        os.close(fd)
    return {"sha256": actual, "bytes": count}


def write_manifest(path, manifest):
    raw = (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode()
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                           0o600), "wb") as output:
        output.write(raw)
        output.flush()
        os.fchmod(output.fileno(), 0o400)
        os.fsync(output.fileno())
    return hashlib.sha256(raw).hexdigest()


def stage(binary, expected, destination, scripts, *, profile=native.OPERATOR_PROFILE):
    digest(expected)
    support_order = (LAUNCHER, *SUPPORT) if profile == native.OPERATOR_PROFILE else sorted(profile.support)
    # Validate the input and every required support member before creation.
    fd, _ = opened(binary, MAX_BINARY_BYTES, True)
    os.close(fd)
    for name in support_order:
        fd, _ = opened(scripts / name, MAX_SCRIPT_BYTES)
        os.close(fd)
    os.mkdir(destination, 0o700)
    # A failed staging operation deliberately leaves an incomplete directory.
    # Never delete, adopt or replace it automatically.
    members = {profile.binary: copy_pinned(binary, destination / profile.binary, MAX_BINARY_BYTES, expected, True)}
    for name in support_order:
        members[name] = copy_pinned(scripts / name, destination / name, MAX_SCRIPT_BYTES)
    manifest = {
        "package_version": profile.version, "product": "binance-usdm-demo",
        "files": members, "native_binary_sha256": expected,
        "authenticated_demo_qualification_claimed": False,
    }
    selected = write_manifest(destination / "manifest.json", manifest)
    fd = os.open(destination, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    return {"package_version": profile.version, "manifest_sha256": selected,
            "native_binary_sha256": expected, "files": sorted(members),
            "authenticated_demo_qualification_claimed": False}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--component", choices=sorted(native.PROFILES), default="operator")
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--binary-sha256", required=True)
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    try:
        receipt = stage(args.binary, args.binary_sha256, args.output,
                        Path(__file__).resolve().parent, profile=native.PROFILES[args.component])
    except Refusal as exc:
        print("Futures demo staging refused: " + str(exc), file=sys.stderr)
        return 1
    except OSError:
        print("Futures demo staging refused: filesystem failure", file=sys.stderr)
        return 1
    print(json.dumps(receipt, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
