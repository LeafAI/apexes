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
MAX_SUPPORT = 256 * 1024
MAX_MANIFEST = 16384
MANIFEST = "manifest.json"
VERIFY_VERSION = "apexes-futures-demo-install-verification-v1"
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


def canonical_pin(value):
    require(type(value) is str and len(value) == 64 and all(c in HEX for c in value),
            "canonical independently selected SHA-256 required")
    return value


def strict_object(pairs):
    value = {}
    for key, item in pairs:
        require(key not in value, "duplicate installation manifest key")
        value[key] = item
    return value


def read_member(directory, name, limit):
    path = directory / name
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
                and info.st_nlink == 1 and stat.S_IMODE(info.st_mode) == 0o400
                and 0 < info.st_size <= limit, "private bounded read-only installation member required")
        raw = stream.read(limit + 1)
        require(len(raw) == info.st_size and identity(os.fstat(stream.fileno())) == identity(info)
                and identity(os.lstat(path)) == identity(info), "installation member changed")
    return raw, info


def record(raw):
    return {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}


def check_completion(directory, expected, size, manifest_pin=None):
    # The trusted source checker may independently pin the whole manifest.
    # Without that pin, this is consistency checking only; it cannot establish
    # the provenance of support code or authenticate an executing launcher.
    root = os.lstat(directory)
    require(stat.S_ISDIR(root.st_mode) and root.st_uid == os.geteuid()
            and root.st_mode & 0o077 == 0, "private installation directory required")
    inventory = SUPPORT | {BIN, MANIFEST}
    require(set(os.listdir(directory)) == inventory, "unexpected or absent installation member")
    raw, info = read_member(directory, MANIFEST, MAX_MANIFEST)
    digest = hashlib.sha256(raw).hexdigest()
    if manifest_pin is not None:
        require(hmac.compare_digest(digest, canonical_pin(manifest_pin)),
                "independently selected manifest SHA-256 mismatch")
    try:
        manifest = json.loads(raw, object_pairs_hook=strict_object)
    except (ValueError, RecursionError):
        raise Refusal("invalid installation manifest") from None
    require(type(manifest) is dict and set(manifest) == {
        "package_version", "product", "native_binary_sha256", "files",
        "authenticated_demo_qualification_claimed"
    } and manifest["package_version"] == PACKAGE_VERSION
            and manifest["product"] == "binance-usdm-demo"
            and manifest["native_binary_sha256"] == expected
            and manifest["authenticated_demo_qualification_claimed"] is False,
            "installation manifest selection mismatch")
    files = manifest["files"]
    require(type(files) is dict and set(files) == SUPPORT | {BIN},
            "incomplete installation manifest")
    expected_records = {BIN: {"sha256": expected, "bytes": size}}
    identities = {MANIFEST: identity(info)}
    for name in sorted(SUPPORT):
        member, info = read_member(directory, name, MAX_SUPPORT)
        expected_records[name] = record(member)
        identities[name] = identity(info)
    canonical = {**manifest, "files": expected_records}
    # Byte equality rejects noncanonical or duplicate fields and JSON type
    # confusion (e.g. true for a byte count of 1), as well as all hash drift.
    require(raw == (json.dumps(canonical, sort_keys=True, indent=2) + "\n").encode(),
            "installation member digest or canonical manifest mismatch")
    require(all(identity(os.lstat(directory / name)) == prior
                for name, prior in identities.items()), "installation member changed")
    require(set(os.listdir(directory)) == inventory and identity(os.lstat(directory)) == identity(root),
            "installation directory changed")
    return {"version": VERIFY_VERSION, "product": "binance-usdm-demo",
            "package_version": PACKAGE_VERSION, "binary_sha256": expected,
            "manifest_sha256": digest, "files": expected_records,
            "independent_manifest_pin_matched": manifest_pin is not None,
            "local_installation_consistent": True,
            "support_code_provenance_attested": False,
            "native_execution_authorized": False,
            "authenticated_demo_qualification_claimed": False}



def verify_binary(directory, expected, manifest_pin=None):
    canonical_pin(expected)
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
        check_completion(directory, expected, count, manifest_pin)
        require(identity(os.lstat(path)) == identity(before) and identity(os.fstat(fd)) == identity(before),
                "native executable changed during installation verification")
        return fd, path, before
    except BaseException:
        os.close(fd)
        raise


def verify_installation(directory, expected, manifest_pin):
    canonical_pin(manifest_pin)
    fd, path, before = verify_binary(directory, expected, manifest_pin)
    try:
        result = check_completion(directory, expected, before.st_size, manifest_pin)
        require(identity(os.lstat(path)) == identity(before) and identity(os.fstat(fd)) == identity(before),
                "native executable changed during installation verification")
        return result
    finally:
        os.close(fd)


def launch(directory, expected, arguments, manifest_pin=None):
    require(arguments and arguments[0] in ACTIONS, "explicit supported action required")
    # The native CLI performs the same complete plan/role/contract admission
    # as the source-tree launcher. Never fill in any missing confirmation.
    fd, path, before = verify_binary(directory, expected, manifest_pin)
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
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("--binary-sha256", required=True)
    p.add_argument("--manifest-sha256")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--verify-install", type=Path)
    mode.add_argument("--launch-install", type=Path)
    p.add_argument("action", nargs="?", choices=sorted(ACTIONS))
    p.add_argument("arguments", nargs=argparse.REMAINDER)
    args = p.parse_args()
    try:
        if args.verify_install is not None:
            require(args.action is None and not args.arguments and args.manifest_sha256 is not None,
                    "offline verification requires independent binary and manifest pins, no action")
            result = verify_installation(args.verify_install.absolute(), args.binary_sha256, args.manifest_sha256)
            print(json.dumps(result, sort_keys=True, indent=2))
            return 0
        require(args.action is not None, "explicit supported action required")
        if args.launch_install is not None:
            require(args.manifest_sha256 is not None,
                    "selected installation launch requires independent manifest pin")
        directory = (args.launch_install.absolute() if args.launch_install is not None
                     else Path(__file__).absolute().parent)
        launch(directory, args.binary_sha256, [args.action, *args.arguments], args.manifest_sha256)
    except Refusal as exc:
        print("Futures demo native launch refused: " + str(exc), file=sys.stderr)
        return 1
    except OSError:
        print("Futures demo native launch refused: native executable unavailable", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
