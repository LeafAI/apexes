#!/usr/bin/env python3
"""Transfer exact signed production dossier preimages for offline review.

This is an integrity and signature review, not production authorization.
The bounded binary format has fixed frame order and no archive filenames.
"""
import argparse
from contextlib import ExitStack, contextmanager
import hashlib
import os
from pathlib import Path
import stat
import struct
import subprocess
import sys
import tempfile

import canary_audit as audit
import production_release_gate as gate
import signed_production_gates as signed

MAGIC = b"APEXES-PRODUCTION-DOSSIER-V1\n"
MAX_ARCHIVE = 256 * 1024 * 1024
BLOCK = 65536
require = audit.require


def validate_pins(args):
    require(type(args.commit) is str and gate.COMMIT.fullmatch(args.commit),
            "invalid selected commit")
    for name in ("release_sha256", "manifest_sha256", "registry_sha256", "bundle_sha256"):
        audit.sha(getattr(args, name))


def read_exact(stream, length):
    raw = stream.read(length)
    require(len(raw) == length, "truncated archive frame")
    return raw


class Framer:
    """Stream exact preimages without retaining large evidence in RAM."""
    def __init__(self, stream):
        self.stream = stream
        self.digest = hashlib.sha256()
        self.total = 0

    def account(self, raw):
        self.total += len(raw)
        require(self.total <= MAX_ARCHIVE, "combined archive capacity exceeded")
        self.digest.update(raw)

    def write(self, raw):
        self.account(raw)
        require(self.stream.write(raw) == len(raw), "short archive write")

    def read(self, length):
        require(0 <= length <= MAX_ARCHIVE - self.total, "combined archive capacity exceeded")
        raw = read_exact(self.stream, length)
        self.account(raw)
        return raw

    def write_frame(self, raw, limit):
        require(0 < len(raw) <= limit, "frame size outside bounds")
        self.write(struct.pack(">Q", len(raw)))
        self.write(raw)

    def read_length(self, limit):
        length = struct.unpack(">Q", self.read(8))[0]
        require(0 < length <= limit and length <= MAX_ARCHIVE - self.total,
                "frame size outside bounds")
        return length

    def read_frame(self, limit):
        return self.read(self.read_length(limit))

    def write_evidence(self, fd, expected):
        size = os.fstat(fd).st_size
        require(0 < size <= gate.MAX_EVIDENCE, "evidence size outside bounds")
        self.write(struct.pack(">Q", size))
        digest = hashlib.sha256()

        def consume(block):
            self.write(block)
            digest.update(block)

        before = self.total
        gate.read_regular(fd, gate.MAX_EVIDENCE, consume)
        require(self.total - before == size and digest.hexdigest() == expected,
                "evidence preimage differs")

    def read_evidence(self, output, expected):
        remaining = self.read_length(gate.MAX_EVIDENCE)
        digest = hashlib.sha256()
        while remaining:
            raw = self.read(min(BLOCK, remaining))
            remaining -= len(raw)
            digest.update(raw)
            require(output.write(raw) == len(raw), "short evidence write")
        require(digest.hexdigest() == expected, "evidence preimage differs")


def evidence_paths(dossier, args):
    # Strict metadata admission before creating any paths. The existing
    # verifier will independently rehash all files and verify every signature.
    require(type(dossier) is dict and set(dossier) == {
        "schema_version", "commit", "release_sha256", "gates"}, "invalid dossier fields")
    require(type(dossier["schema_version"]) is int and dossier["schema_version"] == 1,
            "unsupported dossier schema")
    require(dossier["commit"] == args.commit and dossier["release_sha256"] == args.release_sha256,
            "dossier release differs")
    rows = dossier["gates"]
    require(type(rows) is dict and set(rows) == set(gate.GATES), "invalid gate inventory")
    paths, pins = set(), set()
    for name in gate.GATES:
        row = rows[name]
        signed.exact(row, ("kind", "status", "reviewer", "evidence", "sha256"))
        require(row["kind"] == gate.GATES[name] and row["status"] == "passed",
                "gate disposition differs")
        signed.identifier(row["reviewer"])
        pin = audit.sha(row["sha256"])
        path = row["evidence"]
        require(type(path) is str and 0 < len(path) <= 512, "invalid evidence path")
        parts = tuple(path.split("/"))
        require(len(parts) <= 32 and all(p not in ("", ".", "..") and "\x00" not in p
                                         for p in parts), "unsafe evidence path")
        require(parts not in paths and pin not in pins, "duplicate evidence")
        paths.add(parts)
        pins.add(pin)
    # Refuse file/directory collisions including the private manifest name.
    reserved = ("manifest.json",)
    require(reserved not in paths, "reserved manifest path")
    for path in paths:
        require(path[0] != reserved[0], "reserved manifest path")
        require(not any(path[:n] in paths for n in range(1, len(path))),
                "evidence path collision")
    return rows


@contextmanager
def source_evidence(root_fd, relative):
    """Open beneath an already selected dossier directory; recheck identity."""
    parts = relative.split("/")
    with ExitStack() as stack:
        parent = root_fd
        chain = []
        for name in parts[:-1]:
            child = gate.open_directory(name, dir_fd=parent)
            stack.callback(os.close, child)
            chain.append((parent, name, child, gate.identity(os.fstat(child))))
            parent = child
        fd = os.open(parts[-1], os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=parent)
        stack.callback(os.close, fd)
        before = gate.identity(os.fstat(fd))
        yield fd
        require(before == gate.identity(os.fstat(fd)) ==
                gate.identity(os.stat(parts[-1], dir_fd=parent, follow_symlinks=False)),
                "evidence identity changed")
        for parent, name, child, snapshot in reversed(chain):
            require(snapshot == gate.identity(os.fstat(child)) ==
                    gate.identity(os.stat(name, dir_fd=parent, follow_symlinks=False)),
                    "evidence directory changed")


@contextmanager
def exclusive_output(path):
    """Publish only a complete verified file; no overwrite or symlink follow."""
    path = Path(path).absolute()
    parent = gate.open_directory(path.parent)
    tmp = None
    try:
        # A private temporary file on the same filesystem, then atomic
        # no-replace publication. A successful hard link is immediately
        # followed by removal of the temporary name.
        name = ".production-dossier-" + os.urandom(16).hex()
        fd = os.open(name, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600,
                     dir_fd=parent)
        tmp = name
        with os.fdopen(fd, "w+b") as output:
            yield output
            output.flush()
            os.fsync(output.fileno())
        require((os.fstat(parent).st_dev, os.fstat(parent).st_ino) ==
                (path.parent.lstat().st_dev, path.parent.lstat().st_ino),
                "output parent changed")
        os.link(tmp, path.name, src_dir_fd=parent, dst_dir_fd=parent, follow_symlinks=False)
        os.unlink(tmp, dir_fd=parent)
        tmp = None
        os.fsync(parent)
    finally:
        if tmp is not None:
            os.unlink(tmp, dir_fd=parent)
        os.close(parent)


def checked_metadata(args, manifest, registry, bundle):
    for raw, name in ((manifest, "manifest"), (registry, "registry"), (bundle, "bundle")):
        require(signed.sha(raw) == getattr(args, name + "_sha256"), "metadata preimage differs")
    dossier = audit.parse(manifest, gate.MAX_MANIFEST)
    rows = evidence_paths(dossier, args)
    selected, reviewers = signed.registry(registry)
    signed.bundle(bundle, args, selected)
    for name in gate.GATES:
        signed.review_statement(dossier, args.manifest_sha256, args.registry_sha256,
                                selected, reviewers, name)
    return rows


def verify_stream(args, stream):
    """Reconstruct only selected files in a disposable private directory."""
    validate_pins(args)
    framed = Framer(stream)
    require(framed.read(len(MAGIC)) == MAGIC, "unsupported archive format")
    manifest = framed.read_frame(gate.MAX_MANIFEST)
    registry = framed.read_frame(signed.MAX_REGISTRY)
    bundle = framed.read_frame(signed.MAX_BUNDLE)
    rows = checked_metadata(args, manifest, registry, bundle)
    with tempfile.TemporaryDirectory(prefix="production-dossier-review-") as root:
        root = Path(root)
        dossier_root = root / "dossier"
        dossier_root.mkdir(mode=0o700)
        for name in gate.GATES:
            row = rows[name]
            path = dossier_root.joinpath(*row["evidence"].split("/"))
            path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "wb") as output:
                framed.read_evidence(output, row["sha256"])
        require(stream.read(1) == b"", "unexpected trailing archive data")
        pin = framed.digest.hexdigest()
        require(pin == audit.sha(args.archive_sha256), "archive digest differs")
        selection = argparse.Namespace(**vars(args))
        selection.manifest = dossier_root / "manifest.json"
        selection.registry = root / "registry.json"
        selection.bundle = root / "signatures.json"
        for path, data in ((selection.manifest, manifest), (selection.registry, registry),
                           (selection.bundle, bundle)):
            audit.write_exclusive(path, data)
        result = signed.verify(selection)
        return result | {"kind": "portable_signed_production_dossier_review",
                         "archive_sha256": pin, "archive_bytes": framed.total,
                         "exact_preimages_verified": True}


def export(args):
    validate_pins(args)
    # The source directory can change while bytes are copied; check the exact
    # copied preimages and run the same offline reviewer before publishing.
    signed.dossier_check(args)
    with exclusive_output(args.output) as output:
        with ExitStack() as stack:
            manifest, _ = stack.enter_context(audit.pinned_regular(
                args.manifest, gate.MAX_MANIFEST, args.manifest_sha256))
            registry, _ = stack.enter_context(audit.pinned_regular(
                args.registry, signed.MAX_REGISTRY, args.registry_sha256))
            bundle, _ = stack.enter_context(audit.pinned_regular(
                args.bundle, signed.MAX_BUNDLE, args.bundle_sha256))
            rows = checked_metadata(args, manifest, registry, bundle)
            root = gate.open_directory(Path(args.manifest).parent)
            stack.callback(os.close, root)
            framed = Framer(output)
            framed.write(MAGIC)
            for raw, limit in ((manifest, gate.MAX_MANIFEST), (registry, signed.MAX_REGISTRY),
                               (bundle, signed.MAX_BUNDLE)):
                framed.write_frame(raw, limit)
            for name in gate.GATES:
                row = rows[name]
                with source_evidence(root, row["evidence"]) as fd:
                    framed.write_evidence(fd, row["sha256"])
            pin = framed.digest.hexdigest()
            output.flush()
            output.seek(0)
            selection = argparse.Namespace(**vars(args))
            selection.archive_sha256 = pin
            result = verify_stream(selection, output)
            signed.dossier_check(args)
        return result


def review(args):
    path = Path(args.archive).absolute()
    with ExitStack() as stack:
        parent = gate.open_directory(path.parent)
        stack.callback(os.close, parent)
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        stream = stack.enter_context(os.fdopen(fd, "rb"))
        parent_before = gate.identity(os.fstat(parent))
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                and 0 < before.st_size <= MAX_ARCHIVE, "unsafe archive file")
        result = verify_stream(args, stream)
        require(gate.identity(before) == gate.identity(os.fstat(fd)) ==
                gate.identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
                "archive identity changed")
        require(parent_before == gate.identity(os.fstat(parent)) == gate.identity(path.parent.lstat()),
                "archive parent identity changed")
        require(result["archive_bytes"] == before.st_size, "archive size differs")
        return result


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    for name in ("commit", "release-sha256", "manifest-sha256", "registry-sha256", "bundle-sha256"):
        p.add_argument("--" + name, required=True)
    sub = p.add_subparsers(dest="action", required=True)
    e = sub.add_parser("export", allow_abbrev=False)
    for name in ("manifest", "registry", "bundle", "output"):
        e.add_argument("--" + name, required=True, type=Path)
    r = sub.add_parser("review", allow_abbrev=False)
    r.add_argument("--archive", required=True, type=Path)
    r.add_argument("--archive-sha256", required=True)
    r.add_argument("--output", required=True, type=Path)
    return p


def main():
    args = parser().parse_args()
    try:
        if args.action == "export":
            sys.stdout.buffer.write(audit.canonical(export(args)))
        else:
            audit.write_exclusive(args.output, audit.canonical(review(args)))
        return 0
    except (ValueError, TypeError, KeyError, OSError, RuntimeError, OverflowError,
            RecursionError, subprocess.SubprocessError):
        print("Portable production dossier refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
