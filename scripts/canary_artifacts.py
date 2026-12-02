#!/usr/bin/env python3
"""Offline shadow release byte verification; never deploy or execute artifacts."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import sys

from canary_release import Journal, canonical, identity, read_document, release, require

MAX_ARTIFACT = 1024 * 1024 * 1024
MAX_CONFIG = 4 * 1024 * 1024


def hash_leaf(directory_fd, name, limit):
    # Fixed names derived from validated identities, never user paths.
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
    with os.fdopen(fd, 'rb') as stream:
        before = os.fstat(stream.fileno())
        require(stat.S_ISREG(before.st_mode) and 0 < before.st_size <= limit,
                'invalid release file')
        digest = hashlib.sha256()
        total = 0
        for block in iter(lambda: stream.read(65536), b''):
            total += len(block)
            require(total <= limit, 'release file exceeds limit')
            digest.update(block)
        after = os.fstat(stream.fileno())
        require(total == before.st_size == after.st_size and
                before.st_mtime_ns == after.st_mtime_ns and
                before.st_ctime_ns == after.st_ctime_ns, 'release file changed')
        return {'bytes': total, 'sha256': digest.hexdigest()}


def verify_release(root_fd, value):
    value = release(value)
    key = identity(value)
    fd = os.open(key, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root_fd)
    try:
        binary = hash_leaf(fd, 'artifact', MAX_ARTIFACT)
        config = hash_leaf(fd, 'config', MAX_CONFIG)
        require(binary['sha256'] == value['artifact_sha256'] and
                config['sha256'] == value['config_sha256'], 'release digest mismatch')
    finally:
        os.close(fd)
    return {'release_id': key, 'artifact': binary, 'config': config}


def verify_snapshot(database, genesis, root):
    state = Journal.inspect_existing(database, genesis)
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        selections = {}
        verified = {}
        for role in ('stable', 'candidate', 'previous'):
            value = state[role]
            if value is None:
                selections[role] = None
                continue
            key = identity(value)
            if key not in verified:
                verified[key] = verify_release(fd, value)
            selections[role] = verified[key]
    finally:
        os.close(fd)
    # A concurrent policy transition invalidates this observation. This is
    # not a deployment lock: the head can change immediately after this read.
    require(Journal.inspect_existing(database, genesis) == state, 'policy head changed')
    return {
        'schema_version': 1,
        'kind': 'shadow_release_artifact_verification',
        'generation': state['generation'],
        'policy_state_sha256': hashlib.sha256(canonical(state).encode()).hexdigest(),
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
    args = parser.parse_args()
    try:
        result = verify_snapshot(args.database, read_document(args.genesis_release),
                                 args.artifact_root)
    except (ValueError, TypeError, KeyError, OSError, sqlite3.Error, RecursionError):
        print('Shadow release artifact verification refused', file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
