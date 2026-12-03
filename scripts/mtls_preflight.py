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
        usage = openssl(root, 'x509', '-in', name, '-noout', '-ext', 'keyUsage').decode('ascii').splitlines()
        require(len(usage) == 2 and usage[0].strip() == 'X509v3 Key Usage: critical'
                and set(usage[1].strip().split(', ')) == {'Certificate Sign', 'CRL Sign'})
    require(openssl(root, 'x509', '-in', 'server-ca.crt', '-noout', '-pubkey') !=
            openssl(root, 'x509', '-in', 'client-ca.crt', '-noout', '-pubkey'))
    # Bind the signed CRL to the selected client root's subject, not merely
    # its signing key. Restrict to OpenSSL's canonical RFC2253 representation.
    issuer = openssl(root, 'crl', '-in', 'client-ca.crl', '-noout', '-issuer', '-nameopt', 'RFC2253')
    subject = openssl(root, 'x509', '-in', 'client-ca.crt', '-noout', '-subject', '-nameopt', 'RFC2253')
    require(issuer.startswith(b'issuer=') and subject.startswith(b'subject=')
            and issuer[len(b'issuer='):] == subject[len(b'subject='):])
    # OpenSSL crl historically reports verification failure via stderr even
    # with exit zero. Require the explicit success diagnostic as well.
    result = subprocess.run(['openssl', 'crl', '-in', 'client-ca.crl', '-noout', '-verify',
                             '-CAfile', 'client-ca.crt', '-no-CApath', '-no-CAstore'],
                            cwd=root, stdin=subprocess.DEVNULL, capture_output=True, timeout=10)
    require(result.returncode == 0 and result.stderr.strip() == b'verify OK')
    # This profile only accepts full direct CRLs with a CRL number and
    # no entry extensions. Refuse delta/partitioned/indirect CRLs rather
    # than accidentally treating a subset as the whole revocation list.
    description = openssl(root, 'crl', '-in', 'client-ca.crl', '-noout', '-text').decode('ascii').splitlines()
    require(sum(line.strip() == 'Version 2 (0x1)' for line in description) == 1)
    require(sum(line.strip() == 'CRL extensions:' for line in description) == 1)
    index = next(i for i, line in enumerate(description) if line.strip() == 'CRL extensions:')
    require(len(description) > index + 3
            and description[index + 1].strip() == 'X509v3 CRL Number:'
            and re.fullmatch(r'[0-9]+', description[index + 2].strip()) is not None
            and description[index + 3].strip() in ('Revoked Certificates:', 'No Revoked Certificates.'))
    require(not any('extensions:' in line.lower() for line in description[index + 3:]))
    dates = openssl(root, 'crl', '-in', 'client-ca.crl', '-noout', '-lastupdate', '-nextupdate',
                    '-dateopt', 'iso_8601').decode('ascii').splitlines()
    require(len(dates) == 2 and dates[0].startswith('lastUpdate=') and dates[1].startswith('nextUpdate='))
    start, end = [datetime.fromisoformat(line.split('=', 1)[1].replace('Z', '+00:00')) for line in dates]
    now = datetime.now(timezone.utc)
    require(start <= now and end > now + timedelta(seconds=margin))
    return end.isoformat()


def preflight(bundle, server_ca, expected_server_ca, expected_client_ca, margin=3600):
    require(type(margin) is int and 60 <= margin <= 86400)
    for value in (expected_server_ca, expected_client_ca):
        require(re.fullmatch(r'[0-9a-f]{64}', value) is not None)
    bundle = Path(bundle)
    inputs = {name: read_leaf(bundle / name, private=name == 'server.key')
              for name in ('server.crt', 'server.key', 'client-ca.crt', 'client-ca.crl')}
    inputs['server-ca.crt'] = read_leaf(server_ca)
    require(sha(inputs['server-ca.crt']) == expected_server_ca
            and sha(inputs['client-ca.crt']) == expected_client_ca)
    for name in ('server.crt', 'server-ca.crt', 'client-ca.crt'):
        pem_single(inputs[name], 'CERTIFICATE')
    pem_single(inputs['client-ca.crl'], 'X509 CRL')
    # Temporary private snapshot binds every OpenSSL check to identical bytes.
    with tempfile.TemporaryDirectory(prefix='apexes-mtls-preflight-') as tmp:
        root = Path(tmp)
        for name, data in inputs.items():
            with os.fdopen(os.open(root / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'wb') as out:
                out.write(data)
        public_key = verify_server(root, margin)
        crl_end = verify_client_trust(root, margin)
    return {'schema_version': 1, 'kind': 'offline_mtls_preflight',
            'hostname': HOST, 'minimum_remaining_seconds': margin,
            'server_public_key_sha256': public_key, 'crl_next_update': crl_end,
            'sha256': {name: sha(data) for name, data in inputs.items() if name != 'server.key'},
            'deployment_authorized': False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bundle', required=True, type=Path)
    parser.add_argument('--server-ca', required=True, type=Path)
    parser.add_argument('--server-ca-sha256', required=True)
    parser.add_argument('--client-ca-sha256', required=True)
    parser.add_argument('--minimum-remaining-seconds', type=int, default=3600)
    args = parser.parse_args()
    try:
        receipt = preflight(args.bundle, args.server_ca, args.server_ca_sha256,
                            args.client_ca_sha256, args.minimum_remaining_seconds)
    except (ValueError, OSError, subprocess.SubprocessError, IndexError, UnicodeError):
        print('mTLS certificate preflight refused', file=sys.stderr)
        return 2
    print(json.dumps(receipt, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
