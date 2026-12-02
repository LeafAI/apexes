#!/usr/bin/env python3
"""Offline shadow release byte verification; never deploy or execute artifacts."""
import hashlib
import os
from pathlib import Path
import stat

from canary_release import HEX, identity, release, require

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
