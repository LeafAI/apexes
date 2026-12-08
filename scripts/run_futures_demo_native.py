#!/usr/bin/env python3
"""Launch an explicitly selected staged native Futures demo operator.

No Cargo, PATH lookup, implicit action, build, download, or network fallback.
The independently retained binary digest is mandatory on every invocation.
Use only a trusted, locally controlled installation directory.
"""
import argparse
import hashlib
import hmac
import json
import os
from pathlib import Path
import stat
import sys

BIN = "futures-demo-operator"
PACKAGE_VERSION = "apexes-futures-demo-native-v4"
SUPPORT = {"run_futures_demo_native.py", "review_futures_demo_operator.py",
           "bundle_futures_demo_evidence.py", "review_futures_demo_setup.py",
           "bundle_futures_demo_setup.py", "review_futures_demo_recovery.py",
           "bundle_futures_demo_recovery.py", "rehearse_futures_demo_recovery.py",
           "review_futures_demo_flat_readiness.py",
           "review_futures_demo_paired_audit.py",
           "review_futures_demo_archived_audit.py",
           "review_futures_demo_finalization.py",
           "review_futures_demo_terminal.py", "bundle_futures_demo_terminal.py",
           "prepare_futures_demo_workspace.py", "apply_futures_demo_native_grants.py",
           "grant_futures_demo_runtime.sql", "prepare_futures_demo_native_schema.py",
           "prepare_futures_demo_schema.sql", "qualify_futures_demo_native_setup.py"}
MAX_BYTES = 512 * 1024 * 1024
ACTIONS = {"plan", "inspect-db", "provision", "observe", "inspect-recovery", "audit-recovery", "audit-recovery-income", "audit-recovery-history", "audit-recovery-flat", "inspect-local-archive", "preserve-local-archive", "audit-archived-flat", "finalize-archived-flat", "inspect-finalized-archive", "reconcile-terminal", "prepare-execute",
           "check-runtime", "execute"}
HEX = frozenset("0123456789abcdef")


class Refusal(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise Refusal(message)


def identity(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
            info.st_ctime_ns, info.st_mode, info.st_uid, info.st_nlink)


def check_completion(directory, expected, size):
    # The manifest is a completion marker, not the source of the binary
    # trust pin. The staged launcher and support code must come from a
    # trusted checkout; this cannot authenticate its own Python source.
    path = directory / "manifest.json"
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and
                info.st_nlink == 1 and info.st_mode & 0o277 == 0 and
                0 < info.st_size <= 16384, "private complete installation manifest required")
        raw = stream.read(16385)
        require(len(raw) == info.st_size, "installation manifest changed")
    try:
        manifest = json.loads(raw)
    except (ValueError, RecursionError):
        raise Refusal("invalid installation manifest") from None
    require(type(manifest) is dict and manifest.get("package_version") == PACKAGE_VERSION and
            manifest.get("product") == "binance-usdm-demo" and
            manifest.get("native_binary_sha256") == expected and
            manifest.get("authenticated_demo_qualification_claimed") is False,
            "installation manifest selection mismatch")
    files = manifest.get("files")
    require(type(files) is dict and set(files) == SUPPORT | {BIN},
            "incomplete installation manifest")
    require(files[BIN] == {"sha256": expected, "bytes": size},
            "installation binary manifest mismatch")
    for name in SUPPORT:
        member = os.lstat(directory / name)
        require(stat.S_ISREG(member.st_mode) and member.st_uid == os.geteuid() and
                member.st_nlink == 1 and member.st_mode & 0o277 == 0,
                "private support file required")


def verify_binary(directory, expected):
    require(len(expected) == 64 and all(c in HEX for c in expected),
            "canonical independently selected SHA-256 required")
    root = os.lstat(directory)
    require(stat.S_ISDIR(root.st_mode) and root.st_uid == os.geteuid() and
            root.st_mode & 0o077 == 0, "private installation directory required")
    path = directory / BIN
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_uid == os.geteuid() and
                before.st_nlink == 1 and before.st_mode & 0o277 == 0 and
                before.st_mode & 0o7000 == 0 and before.st_mode & 0o100,
                "private read-only native executable required")
        require(0 < before.st_size <= MAX_BYTES, "native executable size outside bounds")
        digest = hashlib.sha256()
        count = 0
        while True:
            chunk = os.read(fd, min(1024 * 1024, MAX_BYTES + 1 - count))
            if not chunk:
                break
            count += len(chunk)
            require(count <= MAX_BYTES, "native executable size outside bounds")
            digest.update(chunk)
        require(count == before.st_size and identity(os.fstat(fd)) == identity(before) and
                identity(os.lstat(path)) == identity(before), "native executable changed")
        require(hmac.compare_digest(digest.hexdigest(), expected), "native executable digest mismatch")
        check_completion(directory, expected, count)
        return fd, path, before
    except BaseException:
        os.close(fd)
        raise


def launch(directory, expected, arguments):
    require(arguments and arguments[0] in ACTIONS, "explicit supported action required")
    # The native CLI performs the same complete plan/role/contract admission
    # as the source-tree launcher. Never fill in any missing confirmation.
    fd, path, before = verify_binary(directory, expected)
    try:
        require(identity(os.lstat(path)) == identity(before), "native executable changed")
        # Linux supports fd-based exec (eliminating the pathname replacement
        # window). Darwin does not; use the validated private path there.
        # A trusted owner-controlled directory is required on both platforms.
        if os.execve in os.supports_fd:
            os.set_inheritable(fd, True)
            os.execve(fd, [str(path), *arguments], os.environ)
        else:
            os.execve(path, [str(path), *arguments], os.environ)
    finally:
        os.close(fd)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary-sha256", required=True)
    p.add_argument("action", choices=sorted(ACTIONS))
    p.add_argument("arguments", nargs=argparse.REMAINDER)
    args = p.parse_args()
    try:
        launch(Path(__file__).absolute().parent, args.binary_sha256,
               [args.action, *args.arguments])
    except Refusal as exc:
        print("Futures demo native launch refused: " + str(exc), file=sys.stderr)
        return 1
    except OSError:
        print("Futures demo native launch refused: native executable unavailable", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
