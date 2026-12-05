#!/usr/bin/env python3
"""Offline shadow release byte verification; never deploy or execute artifacts."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys

from canary_release import HEX, Journal, canonical, identity, read_document, release, require
from production_release_gate import identity as file_identity, read_regular

MAX_ARTIFACT = 1024 * 1024 * 1024
MAX_CONFIG = 4 * 1024 * 1024


def hash_leaf(directory_fd, name, limit, observed=None):
    # Fixed names derived from validated identities, never user paths.
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
    try:
        before = file_identity(os.fstat(fd))
        digest = hashlib.sha256()
        total = 0

        def consume(block):
            nonlocal total
            total += len(block)
            digest.update(block)

        read_regular(fd, limit, consume)
        require(before == file_identity(os.fstat(fd)) ==
                file_identity(os.stat(name, dir_fd=directory_fd, follow_symlinks=False)),
                "release leaf identity changed")
        if observed is not None:
            observed[name] = before
        return {'bytes': total, 'sha256': digest.hexdigest()}
    finally:
        os.close(fd)


def check_directory(fd, path, before, *, dir_fd=None):
    require(file_identity(os.fstat(fd)) == before and
            file_identity(os.stat(path, dir_fd=dir_fd, follow_symlinks=False)) == before,
            "release directory changed")


def verify_release(root_fd, value, observed=None):
    value = release(value)
    key = identity(value)
    fd = os.open(key, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root_fd)
    try:
        before = file_identity(os.fstat(fd))
        leaves = {}
        binary = hash_leaf(fd, 'artifact', MAX_ARTIFACT, leaves)
        config = hash_leaf(fd, 'config', MAX_CONFIG, leaves)
        require(binary['sha256'] == value['artifact_sha256'] and
                config['sha256'] == value['config_sha256'], 'release digest mismatch')
        check_directory(fd, key, before, dir_fd=root_fd)
        if observed is not None:
            observed[key] = (before, leaves)
    finally:
        os.close(fd)
    return {'release_id': key, 'artifact': binary, 'config': config}


def verify_release_root(root_path, value):
    """Verify one selected release while pinning its root and parent identities."""
    root = Path(root_path).absolute()
    require(root.name not in ("", ".", ".."), "invalid artifact root")
    parent = os.open(root.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = file_identity(os.fstat(parent))
        root_fd = os.open(root.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                          dir_fd=parent)
        try:
            root_before = file_identity(os.fstat(root_fd))
            check_directory(root_fd, root.name, root_before, dir_fd=parent)
            result = verify_release(root_fd, value)
            check_directory(root_fd, root.name, root_before, dir_fd=parent)
            require(parent_before == file_identity(os.fstat(parent))
                    == file_identity(root.parent.lstat()), "artifact root parent changed")
            return result
        finally:
            os.close(root_fd)
    finally:
        os.close(parent)


def verify_snapshot(database, genesis, root, expected_state_sha256):
    require(isinstance(expected_state_sha256, str) and HEX.fullmatch(expected_state_sha256),
            "invalid expected policy digest")
    state = Journal.inspect_existing(database, genesis)
    state_digest = hashlib.sha256(canonical(state).encode()).hexdigest()
    require(state_digest == expected_state_sha256, "policy selection mismatch")
    root = Path(root).absolute()
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        before = file_identity(os.fstat(fd))
        selections = {}
        verified = {}
        observed = {}
        for role in ('stable', 'candidate', 'previous'):
            value = state[role]
            if value is None:
                selections[role] = None
                continue
            key = identity(value)
            if key not in verified:
                verified[key] = verify_release(fd, value, observed)
            selections[role] = verified[key]
        # The final policy read is inside the root lifetime. This is still
        # a sequential observation, not a deployment lock.
        require(Journal.inspect_existing(database, genesis) == state, 'policy head changed')
        for key, (directory_before, leaves) in observed.items():
            child = os.open(key, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            try:
                check_directory(child, key, directory_before, dir_fd=fd)
                for name, leaf_before in leaves.items():
                    require(file_identity(os.stat(name, dir_fd=child, follow_symlinks=False)) == leaf_before,
                            "previously verified release leaf changed")
                check_directory(child, key, directory_before, dir_fd=fd)
            finally:
                os.close(child)
        check_directory(fd, root, before)
    finally:
        os.close(fd)
    return {
        'schema_version': 1,
        'kind': 'shadow_release_artifact_verification',
        'generation': state['generation'],
        'policy_state_sha256': state_digest,
        'selections': selections,
        'artifact_bytes_verified': True,
        'deployment_authorized': False,
        'shadow_policy_only': True,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database', type=Path, required=True)
    parser.add_argument('--genesis-release', type=Path, required=True)
    parser.add_argument('--artifact-root', type=Path, required=True)
    parser.add_argument('--policy-state-sha256', required=True)
    args = parser.parse_args()
    try:
        result = verify_snapshot(args.database, read_document(args.genesis_release),
                                 args.artifact_root, args.policy_state_sha256)
    except (ValueError, TypeError, KeyError, OSError, sqlite3.Error, RecursionError):
        print('Shadow release artifact verification refused', file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
