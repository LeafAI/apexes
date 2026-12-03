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

from production_release_gate import COMMIT, GATES, HEX, open_directory, require


def write_new(root, name, data):
    fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                 0o600, dir_fd=root)
    with os.fdopen(fd, "wb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    return hashlib.sha256(data).hexdigest()


def initialize(destination, commit, release):
    require(isinstance(commit, str) and COMMIT.fullmatch(commit), "invalid commit")
    require(isinstance(release, str) and HEX.fullmatch(release), "invalid release digest")
    destination = Path(destination)
    require(destination.name not in ("", ".", ".."), "invalid destination")
    parent = open_directory(destination.parent)
    try:
        os.mkdir(destination.name, mode=0o700, dir_fd=parent)
        root = open_directory(destination.name, dir_fd=parent)
        try:
            gates = {}
            for name, kind in GATES.items():
                leaf = name + ".txt"
                payload = (f"BLOCKED — {name}\nRequired category: {kind}\n"
                           "No qualification evidence collected. Independent review required.\n").encode()
                gates[name] = {"kind": kind, "status": "blocked",
                               "reviewer": "review-pending", "evidence": leaf,
                               "sha256": write_new(root, leaf, payload)}
            dossier = {"schema_version": 1, "commit": commit,
                       "release_sha256": release, "gates": gates}
            raw = (json.dumps(dossier, indent=2, sort_keys=True) + "\n").encode()
            digest = write_new(root, "dossier.json", raw)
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
