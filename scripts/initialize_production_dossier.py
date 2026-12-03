#!/usr/bin/env python3
"""Create an explicitly blocked release dossier in a new private directory.

No live calls, evidence collection, review decisions or deployment authorization.
The destination parent must be trusted. Never overwrite an existing dossier.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import stat

from production_release_gate import COMMIT, GATES, HEX, identity, open_directory, read_regular, require


def write_new(root, name, data):
    fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                 0o600, dir_fd=root)
    try:
        with os.fdopen(fd, "wb", closefd=False) as stream:
            stream.write(data)
            stream.flush()
        os.fsync(fd)
        held = os.fstat(fd)
        require(stat.S_ISREG(held.st_mode) and held.st_uid == os.geteuid()
                and stat.S_IMODE(held.st_mode) == 0o600 and held.st_nlink == 1
                and held.st_size == len(data) and identity(held) ==
                identity(os.stat(name, dir_fd=root, follow_symlinks=False)),
                "unsafe dossier output file")
    finally:
        os.close(fd)
    return hashlib.sha256(data).hexdigest()


def check_destination(parent, root, destination, initial):
    held = os.fstat(root)
    named = os.stat(destination.name, dir_fd=parent, follow_symlinks=False)
    require(identity(held) == identity(named) and
            (held.st_dev, held.st_ino) == (initial.st_dev, initial.st_ino) and
            held.st_uid == os.geteuid() and stat.S_IMODE(held.st_mode) == 0o700,
            "unsafe or changed dossier directory")
    parent_held = os.fstat(parent)
    parent_named = destination.parent.lstat()
    require((parent_held.st_dev, parent_held.st_ino) ==
            (parent_named.st_dev, parent_named.st_ino), "dossier parent changed")


def verify_output(root, expected):
    before = identity(os.fstat(root))
    require(set(os.listdir(root)) == set(expected), "dossier inventory changed")
    for name, data in expected.items():
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=root)
        try:
            held = os.fstat(fd)
            require(held.st_uid == os.geteuid() and stat.S_IMODE(held.st_mode) == 0o600,
                    "unsafe dossier output permissions")
            raw = bytearray()
            read_regular(fd, len(data), raw.extend)
            require(raw == data and identity(held) == identity(os.fstat(fd)) ==
                    identity(os.stat(name, dir_fd=root, follow_symlinks=False)),
                    "dossier output changed")
        finally:
            os.close(fd)
    require(before == identity(os.fstat(root)) and set(os.listdir(root)) == set(expected),
            "dossier inventory changed")


def initialize(destination, commit, release):
    require(isinstance(commit, str) and COMMIT.fullmatch(commit), "invalid commit")
    require(isinstance(release, str) and HEX.fullmatch(release), "invalid release digest")
    destination = Path(destination).absolute()
    require(destination.name not in ("", ".", ".."), "invalid destination")
    parent = open_directory(destination.parent)
    try:
        os.mkdir(destination.name, mode=0o700, dir_fd=parent)
        root = open_directory(destination.name, dir_fd=parent)
        try:
            initial = os.fstat(root)
            check_destination(parent, root, destination, initial)
            gates = {}
            expected = {}
            for name, kind in GATES.items():
                check_destination(parent, root, destination, initial)
                leaf = name + ".txt"
                payload = (f"BLOCKED — {name}\nRequired category: {kind}\n"
                           "No qualification evidence collected. Independent review required.\n").encode()
                expected[leaf] = payload
                gates[name] = {"kind": kind, "status": "blocked",
                               "reviewer": "review-pending", "evidence": leaf,
                               "sha256": write_new(root, leaf, payload)}
            dossier = {"schema_version": 1, "commit": commit,
                       "release_sha256": release, "gates": gates}
            raw = (json.dumps(dossier, indent=2, sort_keys=True) + "\n").encode()
            check_destination(parent, root, destination, initial)
            digest = write_new(root, "dossier.json", raw)
            expected["dossier.json"] = raw
            verify_output(root, expected)
            os.fsync(root)
            check_destination(parent, root, destination, initial)
            os.fsync(parent)
            check_destination(parent, root, destination, initial)
            return {"commit": commit, "release_sha256": release,
                    "manifest_sha256": digest, "blocked_gates": sorted(GATES),
                    "dossier_complete": False, "deployment_authorized": False}
        finally:
            os.close(root)
    finally:
        os.close(parent)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--release-sha256", required=True)
    args = parser.parse_args()
    try:
        receipt = initialize(args.destination, args.commit, args.release_sha256)
    except (ValueError, OSError):
        print("Cannot initialize dossier; existing directories are never overwritten. "
              "Inspect any incomplete new directory before retrying elsewhere.", file=sys.stderr)
        return 2
    print(json.dumps(receipt, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
