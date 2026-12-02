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


def verify_server(root, margin):
    openssl(root, 'verify', '-no-CApath', '-no-CAstore', '-CAfile', 'server-ca.crt',
            '-purpose', 'sslserver', '-verify_hostname', HOST, '-x509_strict', 'server.crt')
    # verify_hostname alone can fall back to CN; require the exact DNS SAN.
    san = openssl(root, 'x509', '-in', 'server.crt', '-noout', '-ext', 'subjectAltName')
    require(san.decode('ascii').splitlines()[-1].strip() == 'DNS:' + HOST)
    eku = openssl(root, 'x509', '-in', 'server.crt', '-noout', '-ext', 'extendedKeyUsage')
    require(eku.decode('ascii').splitlines()[-1].strip() == 'TLS Web Server Authentication')
    for name in ('server.crt', 'server-ca.crt', 'client-ca.crt'):
        openssl(root, 'x509', '-in', name, '-noout', '-checkend', str(margin))
    cert_pub = openssl(root, 'x509', '-in', 'server.crt', '-noout', '-pubkey')
    key_pub = openssl(root, 'pkey', '-in', 'server.key', '-passin', 'pass:', '-pubout')
    require(cert_pub == key_pub)
    return sha(cert_pub)


def verify_client_trust(root, margin):
    # Independently selected dedicated direct-issued roots, not a broad CA bundle.
    for name in ('server-ca.crt', 'client-ca.crt'):
        openssl(root, 'verify', '-no-CApath', '-no-CAstore', '-CAfile', name,
                '-check_ss_sig', '-x509_strict', name)
        constraints = openssl(root, 'x509', '-in', name, '-noout', '-ext', 'basicConstraints')
        require(constraints.decode('ascii').splitlines()[-1].strip() == 'CA:TRUE, pathlen:0')
    require(openssl(root, 'x509', '-in', 'server-ca.crt', '-noout', '-pubkey') !=
            openssl(root, 'x509', '-in', 'client-ca.crt', '-noout', '-pubkey'))
    # OpenSSL crl historically reports verification failure via stderr even
    # with exit zero. Require the explicit success diagnostic as well.
    result = subprocess.run(['openssl', 'crl', '-in', 'client-ca.crl', '-noout', '-verify',
                             '-CAfile', 'client-ca.crt', '-no-CApath', '-no-CAstore'],
                            cwd=root, stdin=subprocess.DEVNULL, capture_output=True, timeout=10)
    require(result.returncode == 0 and result.stderr.strip() == b'verify OK')
    dates = openssl(root, 'crl', '-in', 'client-ca.crl', '-noout', '-lastupdate', '-nextupdate',
                    '-dateopt', 'iso_8601').decode('ascii').splitlines()
    require(len(dates) == 2 and dates[0].startswith('lastUpdate=') and dates[1].startswith('nextUpdate='))
    start, end = [datetime.fromisoformat(line.split('=', 1)[1].replace('Z', '+00:00')) for line in dates]
    now = datetime.now(timezone.utc)
    require(start <= now and end > now + timedelta(seconds=margin))
    return end.isoformat()
