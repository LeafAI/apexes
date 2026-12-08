#!/usr/bin/env python3
"""Package or install a selected native macOS Futures demo operator.

Uses an uncompressed, bounded, allowlisted tar with no links, implicit
platform selection, network, execution, or installation overwrite.
Run the installer from a separately trusted checkout; pin both the
archive and native binary from independently selected CI evidence.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import stat
import struct
import sys
import tarfile
import tempfile

import stage_futures_demo_native as stage
import run_futures_demo_native as native

MANIFEST = "manifest.json"
MEMBERS = {stage.BIN, stage.LAUNCHER, *stage.SUPPORT, MANIFEST}
ORDER = sorted(MEMBERS - {MANIFEST}) + [MANIFEST]
MAX_MANIFEST = 16 * 1024
MAX_ARCHIVE = stage.MAX_BINARY_BYTES + 8 * 1024 * 1024
CPUS = {"arm64": 0x0100000C, "x86_64": 0x01000007}
VERSION = "apexes-futures-demo-macos-artifact-v4"
CHUNK = 1024 * 1024


def require(condition, message):
    if not condition:
        raise stage.Refusal(message)


def limit(name, profile=native.OPERATOR_PROFILE):
    return (stage.MAX_BINARY_BYTES if name == profile.binary else
            MAX_MANIFEST if name == MANIFEST else stage.MAX_SCRIPT_BYTES)


def mode(name, profile=native.OPERATOR_PROFILE):
    return 0o500 if name == profile.binary else 0o400


def file_identity(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def checksum(stream, size, *, output=None):
    digest = hashlib.sha256()
    remaining = size
    while remaining:
        data = stream.read(min(CHUNK, remaining))
        require(bool(data), "incomplete selected bytes")
        digest.update(data)
        if output is not None:
            output.write(data)
        remaining -= len(data)
    return digest.hexdigest()


def check_macho(stream, arch):
    require(arch in CPUS, "explicit supported architecture required")
    header = stream.read(32)
    require(len(header) == 32, "missing native Mach-O header")
    magic, cpu, _, kind, _, _, _, _ = struct.unpack("<8I", header)
    require(magic == 0xFEEDFACF and cpu == CPUS[arch] and kind == 2,
            "selected binary is not the requested thin Mach-O executable")


def strict_object(items):
    obj = {}
    for key, value in items:
        require(key not in obj, "duplicate installation manifest key")
        obj[key] = value
    return obj


def check_manifest(raw, records, binary_pin, profile=native.OPERATOR_PROFILE):
    try:
        manifest = json.loads(raw, object_pairs_hook=strict_object)
    except (UnicodeError, ValueError, RecursionError):
        raise stage.Refusal("invalid installation manifest") from None
    expected = {
        "package_version": profile.version, "product": "binance-usdm-demo",
        "files": records, "native_binary_sha256": binary_pin,
        "authenticated_demo_qualification_claimed": False,
    }
    # JSON canonicalization also distinguishes booleans from integers.
    require(raw == (json.dumps(expected, sort_keys=True, indent=2) + "\n").encode()
            and manifest == expected, "installation manifest mismatch")


def member_order(profile):
    return sorted(profile.support | {profile.binary}) + [MANIFEST]


def archive_record(path, arch, binary_pin, archive_pin=None, *, profile=native.OPERATOR_PROFILE):
    order = member_order(profile)
    fd, before = stage.opened(path, MAX_ARCHIVE)
    with os.fdopen(fd, "rb") as source:
        selected = checksum(source, before.st_size)
        require(archive_pin is None or selected == archive_pin, "archive SHA-256 mismatch")
        require(file_identity(os.fstat(source.fileno())) == file_identity(before),
                "archive changed during selection")
        source.seek(0)
        with tarfile.open(fileobj=source, mode="r:") as bundle:
            members = []
            records = {}
            raw = None
            # Do not collect an unbounded list of attacker-selected members.
            for entry in bundle:
                index = len(members)
                require(index < len(order) and entry.name == order[index],
                        "unexpected, repeated or unordered archive member")
                require(entry.type == tarfile.REGTYPE and not entry.pax_headers
                        and not entry.linkname and entry.mode == mode(entry.name, profile)
                        and entry.uid == 0 and entry.gid == 0 and entry.mtime == 0
                        and 0 < entry.size <= limit(entry.name, profile), "unsafe archive member")
                with bundle.extractfile(entry) as data:
                    if entry.name == profile.binary:
                        check_macho(data, arch)
                        data.seek(0)
                    if entry.name == MANIFEST:
                        raw = data.read(MAX_MANIFEST + 1)
                        require(len(raw) == entry.size, "incomplete manifest")
                    else:
                        records[entry.name] = {"sha256": checksum(data, entry.size),
                                               "bytes": entry.size}
                members.append(entry)
            require(len(members) == len(order) and raw is not None,
                    "incomplete archive")
            require(records[profile.binary]["sha256"] == binary_pin, "native binary pin mismatch")
            check_manifest(raw, records, binary_pin, profile)
            require(file_identity(os.fstat(source.fileno())) == file_identity(before),
                    "archive changed while reviewing")
            return {"artifact_version": (VERSION if profile == native.OPERATOR_PROFILE else
                                                 "apexes-futures-demo-relay-macos-artifact-v1"), "product": "binance-usdm-demo",
                    "platform": "macos", "architecture": arch,
                    "archive_sha256": selected, "archive_bytes": before.st_size,
                    "native_binary_sha256": binary_pin,
                    "manifest_sha256": hashlib.sha256(raw).hexdigest(),
                    "authenticated_demo_qualification_claimed": False}, records, raw


def pack(binary, binary_pin, arch, output, *, profile=native.OPERATOR_PROFILE):
    order = member_order(profile)
    stage.digest(binary_pin)
    fd, _ = stage.opened(binary, stage.MAX_BINARY_BYTES, True)
    with os.fdopen(fd, "rb") as source:
        check_macho(source, arch)
    with tempfile.TemporaryDirectory(prefix="futures-demo-macos-") as directory:
        install = Path(directory) / "staged"
        stage.stage(binary, binary_pin, install, Path(__file__).resolve().parent, profile=profile)
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
        with os.fdopen(os.open(output, flags, 0o600), "wb") as stream:
            with tarfile.open(fileobj=stream, mode="w", format=tarfile.USTAR_FORMAT) as bundle:
                for name in order:
                    path = install / name
                    entry = tarfile.TarInfo(name)
                    entry.size = path.stat().st_size
                    entry.mode = mode(name, profile)
                    entry.uid = entry.gid = entry.mtime = 0
                    with path.open("rb") as source:
                        bundle.addfile(entry, source)
            stream.flush()
            os.fchmod(stream.fileno(), 0o400)
            os.fsync(stream.fileno())
    receipt, _, _ = archive_record(output, arch, binary_pin, profile=profile)
    return receipt


def install(archive, archive_pin, binary_pin, arch, destination, *, profile=native.OPERATOR_PROFILE):
    order = member_order(profile)
    stage.digest(archive_pin)
    stage.digest(binary_pin)
    receipt, records, manifest = archive_record(archive, arch, binary_pin, archive_pin, profile=profile)
    # Reopen and reselect the exact archive before copying. The independently
    # pinned member digests are checked again as bytes are written.
    fd, before = stage.opened(archive, MAX_ARCHIVE)
    with os.fdopen(fd, "rb") as source:
        require(checksum(source, before.st_size) == archive_pin, "archive changed before install")
        source.seek(0)
        os.mkdir(destination, 0o700)
        with tarfile.open(fileobj=source, mode="r:") as bundle:
            for name in order[:-1]:
                entry = bundle.next()
                require(entry is not None and entry.name == name
                        and entry.type == tarfile.REGTYPE
                        and entry.size == records[name]["bytes"], "selected member changed")
                flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
                with bundle.extractfile(entry) as data, os.fdopen(
                        os.open(destination / name, flags, 0o600), "wb") as out:
                    require(checksum(data, entry.size, output=out) == records[name]["sha256"],
                            "selected member bytes changed")
                    out.flush()
                    os.fchmod(out.fileno(), mode(name, profile))
                    os.fsync(out.fileno())
            entry = bundle.next()
            require(entry is not None and entry.name == MANIFEST and
                    entry.type == tarfile.REGTYPE and entry.size == len(manifest),
                    "selected manifest changed")
            with bundle.extractfile(entry) as data:
                require(data.read(MAX_MANIFEST + 1) == manifest, "selected manifest bytes changed")
            require(bundle.next() is None, "extra archive member")
        require(file_identity(os.fstat(source.fileno())) == file_identity(before),
                "archive changed during install")
        # Completion marker last. No automatic cleanup or adoption after failure.
        stage.write_manifest(destination / MANIFEST, json.loads(manifest))
        dir_fd = os.open(destination, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    for action in ("pack", "install"):
        p = actions.add_parser(action)
        p.add_argument("--component", choices=sorted(native.PROFILES), default="operator")
        p.add_argument("--architecture", choices=sorted(CPUS), required=True)
        p.add_argument("--binary-sha256", required=True)
        p.add_argument("--output", type=Path, required=True)
        if action == "pack":
            p.add_argument("--binary", type=Path, required=True)
        else:
            p.add_argument("--archive", type=Path, required=True)
            p.add_argument("--archive-sha256", required=True)
    args = parser.parse_args()
    try:
        if args.action == "pack":
            result = pack(args.binary, args.binary_sha256, args.architecture, args.output, profile=native.PROFILES[args.component])
        else:
            result = install(args.archive, args.archive_sha256, args.binary_sha256,
                             args.architecture, args.output, profile=native.PROFILES[args.component])
    except (stage.Refusal, OSError, tarfile.TarError, ValueError, EOFError):
        print("Native macOS artifact refused", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
