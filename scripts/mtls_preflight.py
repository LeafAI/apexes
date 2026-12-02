#!/usr/bin/env python3
"""Offline direct-issued mTLS bundle checks; never starts a proxy."""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile

MAX_INPUT = 256 * 1024
HOST = 'apexes-control.local'


def require(ok):
    if not ok:
        raise ValueError('certificate preflight refused')


def read_leaf(path, *, private=False):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                and 0 < before.st_size <= MAX_INPUT)
        if private:
            require(before.st_uid == os.geteuid() and stat.S_IMODE(before.st_mode) in (0o400, 0o600))
        with os.fdopen(fd, 'rb', closefd=False) as stream:
            data = stream.read(MAX_INPUT + 1)
        after = os.fstat(fd)
        require(len(data) == before.st_size == after.st_size
                and before.st_mtime_ns == after.st_mtime_ns
                and before.st_ctime_ns == after.st_ctime_ns)
        return data
    finally:
        os.close(fd)


def openssl(root, *args):
    result = subprocess.run(['openssl', *args], cwd=root, stdin=subprocess.DEVNULL,
                            capture_output=True, timeout=10, check=False)
    require(result.returncode == 0)
    return result.stdout


def sha(data):
    return hashlib.sha256(data).hexdigest()


def pem_single(data, label):
    # Restrict this initial profile to a single direct-issued identity.
    marker = label.encode('ascii')
    require(re.fullmatch(rb'\s*-----BEGIN ' + marker + rb'-----\s+[A-Za-z0-9+/=\r\n]+-----END ' + marker + rb'-----\s*', data) is not None)
